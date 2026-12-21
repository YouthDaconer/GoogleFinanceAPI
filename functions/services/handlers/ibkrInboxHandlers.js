/**
 * HU 8.3.1 — Las acciones de la Bandeja de operaciones.
 *
 * - `listInbox`: las filas pendientes y resueltas de todas las conexiones del
 *   usuario, en cualquier estado, solo de las cuentas de IBKR asignadas ahora
 *   (RN-8.3-A). Exige la lista de autorizados, no el plan: quien pasó a Free
 *   ve sus filas «en pausa por plan» (Escenario 7, DT-5).
 * - `discardTrade`: descarta una operación pendiente (RN-8.3-F).
 * - `undoDecision`: deshace una decisión vigente (RN-8.3-G).
 * - `indicateCommission` (HU 8.3.2): indica la comisión en la divisa de la
 *   operación cuando IBKR la cobró en otra (RN-8.3-D, RN-8.3.2-A).
 * - `applyAnnulment` (HU 8.3.3): aplica una anulación sobre su operación
 *   original; las dos quedan anuladas y se deshacen en pareja (RN-8.3-E,
 *   RN-8.3.3-B).
 *
 * Las acciones exigen sesión (router), lista de autorizados, plan, que la
 * conexión sea del usuario y esté activa o por vencer, y que la cuenta de IBKR
 * de la fila esté asignada (RN-8.3-K). Repetirlas no tiene efecto doble (DT-6).
 * Solo cambian la operación leída y el contador de pendientes de su lectura:
 * nunca transacciones, activos ni saldos (RN-8.3-H).
 *
 * @module services/handlers/ibkrInboxHandlers
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/refinamiento.md (T4)
 * @see platform-docs/stories/8.3.2-indicar-comision-divisa/refinamiento.md (T2)
 * @see platform-docs/stories/8.3.3-aplicar-anulacion-ibkr/refinamiento.md (T3)
 */

const crypto = require('crypto');
const { HttpsError } = require('firebase-functions/v2/https');
const admin = require('../firebaseAdmin');
const { comprobarAutorizacion } = require('../ibkr/ibkrAccess');
const repo = require('../ibkr/ibkrConnectionsRepository');
const lecturasRepo = require('../ibkr/ibkrReadsRepository');
const bandeja = require('../ibkr/ibkrInboxRules');
const { ESTADOS } = require('../ibkr/ibkrTradeClassification');
const { comprobarAcceso, conexionUtilizable, entradaInvalida } = require('./ibkrHandlers');

/** Un `Trade ID` o un id de decisión: texto corto, sin `/` (id de documento). */
const FORMATO_ID = /^[A-Za-z0-9_.:-]{1,64}$/;

/**
 * Las cuentas de IBKR de una conexión asignadas ahora a una cuenta de
 * portafolio activa: cuenta de IBKR → cuenta de portafolio.
 *
 * @param {{accounts?: Array<{accountId: string, portfolioAccountId: string|null}>}} conexion
 * @param {Set<string>} activas
 * @returns {Map<string, string>}
 */
function cuentasAsignadas(conexion, activas) {
  return new Map((conexion.accounts || [])
    .filter((cuenta) => cuenta.portfolioAccountId && activas.has(cuenta.portfolioAccountId))
    .map((cuenta) => [cuenta.accountId, cuenta.portfolioAccountId]));
}

/**
 * Las filas de la bandeja del usuario (Escenarios 1, 5, 7, 11; RN-8.3-A, RN-8.3-B).
 *
 * @param {{auth: {uid: string}}} context
 * @returns {Promise<{pending: object[], resolved: object[]}>}
 */
async function listInbox(context) {
  const uid = context.auth.uid;
  await comprobarAutorizacion(uid);

  const [conexiones, activas] = await Promise.all([
    repo.leerConexiones(uid),
    repo.cuentasDePortafolioActivas(uid),
  ]);

  const pending = [];
  const resolved = [];
  for (const [connectionId, conexion] of Object.entries(conexiones)) {
    const asignadas = cuentasAsignadas(conexion, activas);
    if (asignadas.size === 0) continue;

    const { pendientes, resueltas, recortada } = await lecturasRepo.filasDeLaBandeja(connectionId);
    if (recortada) {
      console.warn(`[ibkrInboxHandlers][listInbox] userId: ${uid}, connectionId: ${connectionId}, se alcanzó el tope de ${lecturasRepo.TOPE_FILAS_BANDEJA} filas por pestaña`);
    }
    // Las cuentas que dejaron de estar asignadas se ocultan (Escenario 11).
    const pendientesVisibles = pendientes.filter((operacion) => asignadas.has(operacion.accountId));
    // HU 8.3.3: la original de cada anulación pendiente, si está entre lo
    // leído y en una cuenta asignada (Escenario 2, DT-4).
    const originales = await lecturasRepo.operacionesPorTradeId(
      connectionId,
      pendientesVisibles.map(bandeja.originalQueAnula).filter(Boolean),
    );
    const originalDe = (operacion) => {
      const original = originales.get(bandeja.originalQueAnula(operacion));
      return original && asignadas.has(original.accountId) ? original : null;
    };
    const aFila = (operacion, original = null) => bandeja.filaDeLaBandeja(operacion, {
      connectionId,
      tokenLast4: conexion.tokenLast4 || null,
      portfolioAccountId: asignadas.get(operacion.accountId),
      original,
    });
    pending.push(...pendientesVisibles.map((operacion) => aFila(operacion, originalDe(operacion))));
    resolved.push(...resueltas.filter((operacion) => asignadas.has(operacion.accountId)).map((operacion) => aFila(operacion)));
  }

  return { pending, resolved };
}

/**
 * @param {unknown} valor
 * @param {string} nombre
 * @param {string} causa
 * @returns {string}
 */
function idValido(valor, nombre, causa) {
  if (typeof valor !== 'string' || !FORMATO_ID.test(valor)) {
    throw entradaInvalida(`${nombre} no es válido`, { causa });
  }
  return valor;
}

/**
 * Lee la operación y su lectura, aplica la decisión y ajusta el contador, en
 * una transacción: dos clics a la vez no pueden contar dos veces (QA-04).
 *
 * HU 8.3.3: con `pareja`, lee también la otra operación de la pareja (todas
 * las lecturas antes de las escrituras) y guarda las dos, con el contador de
 * la cuenta de cada una.
 *
 * @param {object} params
 * @param {string} params.uid
 * @param {string} params.connectionId
 * @param {string} params.tradeId
 * @param {Map<string, string>} params.asignadas
 * @param {(operacion: object) => string|null} [params.pareja] - El `Trade ID` de la otra, o `null`.
 * @param {(operacion: object, ahora: string, otra: object|null) => {cambio: boolean,
 *   documento?: object, documentoPareja?: object}} params.decidir
 *   `otra`: la otra operación de la pareja, o `null` si no hay o no existe.
 * @returns {Promise<{cambio: boolean, documento?: object, documentoPareja?: object}>}
 */
async function aplicarDecision({ uid, connectionId, tradeId, asignadas, pareja = null, decidir }) {
  const refLectura = lecturasRepo.refLectura(connectionId);
  const refDe = (id) => lecturasRepo.refOperaciones(connectionId).doc(lecturasRepo.idDeOperacion(id));
  const refOperacion = refDe(tradeId);

  return admin.firestore().runTransaction(async (tx) => {
    const [lecturaSnap, operacionSnap] = await Promise.all([tx.get(refLectura), tx.get(refOperacion)]);
    const lectura = lecturaSnap.exists ? lecturaSnap.data() : null;
    if (!lectura || lectura.userId !== uid || !operacionSnap.exists) {
      throw new HttpsError('not-found', 'La operación no existe', { causa: 'operacionNoExiste' });
    }
    const operacion = operacionSnap.data();
    // Una cuenta que ya no está asignada no se ve, así que tampoco se resuelve
    // (Escenario 11).
    if (!asignadas.has(operacion.accountId)) {
      throw new HttpsError(
        'failed-precondition',
        'La cuenta de IBKR de esta operación no está asignada a ninguna cuenta de portafolio',
        { causa: 'cuentaNoAsignada' },
      );
    }

    const idDeLaOtra = pareja ? pareja(operacion) : null;
    const refOtra = idDeLaOtra && idDeLaOtra !== String(tradeId) ? refDe(idDeLaOtra) : null;
    const otraSnap = refOtra ? await tx.get(refOtra) : null;
    const otra = otraSnap && otraSnap.exists ? otraSnap.data() : null;

    const resultado = decidir(operacion, new Date().toISOString(), otra);
    if (!resultado.cambio) return resultado;

    // Con el estado guardado, no el del cambio: un cambio sin `status` no
    // mueve el contador.
    const escrituras = [[refOperacion, operacion, resultado.documento]];
    if (otra && resultado.documentoPareja) escrituras.push([refOtra, otra, resultado.documentoPareja]);
    let pendientes = lectura.pendingByAccount;
    let cambioTotal = 0;
    for (const [ref, antes, documento] of escrituras) {
      const guardada = { ...antes, ...documento };
      tx.set(ref, guardada);
      const cambio = bandeja.cambioDePendientes(antes.status, guardada.status);
      pendientes = bandeja.ajustarPendientes(pendientes, antes.accountId, cambio);
      cambioTotal += Math.abs(cambio);
    }
    if (cambioTotal !== 0) {
      // Solo el contador: el resto de la lectura es del worker.
      tx.update(refLectura, { pendingByAccount: pendientes });
    }
    return resultado;
  });
}

/**
 * Descarta una operación pendiente (Escenario 2, RN-8.3-F). Si ya no está
 * pendiente, no cambia nada (DT-6).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string, tradeId: string}} payload
 * @returns {Promise<{discarded: boolean, decisionId: string|null}>}
 */
async function discardTrade(context, payload) {
  const uid = context.auth.uid;
  const { connectionId, tradeId } = payload || {};

  await comprobarAcceso(uid);
  const { asignadas } = await conexionUtilizable(uid, connectionId);
  idValido(tradeId, 'La operación', 'operacionRequerida');

  const id = crypto.randomUUID();
  const resultado = await aplicarDecision({
    uid,
    connectionId,
    tradeId,
    asignadas,
    decidir: (operacion, ahora) => bandeja.descartar(operacion, { uid, ahora, id }),
  });

  console.log(`[ibkrInboxHandlers][discardTrade] userId: ${uid}, connectionId: ${connectionId}, tradeId: ${tradeId}, descartada: ${resultado.cambio}`);
  return { discarded: resultado.cambio, decisionId: resultado.cambio ? id : null };
}

/**
 * Deshace una decisión vigente (Escenario 3, RN-8.3-G). Con una decisión ya
 * deshecha, reemplazada u otra, no cambia nada (QA-04, DT-6).
 *
 * HU 8.3.3: una anulación aplicada se deshace en las dos operaciones de la
 * pareja, desde la fila de cualquiera de ellas (Escenario 5, RN-8.3.3-B).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string, tradeId: string, decisionId: string}} payload
 * @returns {Promise<{undone: boolean}>}
 */
async function undoDecision(context, payload) {
  const uid = context.auth.uid;
  const { connectionId, tradeId, decisionId } = payload || {};

  await comprobarAcceso(uid);
  const { asignadas } = await conexionUtilizable(uid, connectionId);
  idValido(tradeId, 'La operación', 'operacionRequerida');
  idValido(decisionId, 'La decisión', 'decisionRequerida');

  const resultado = await aplicarDecision({
    uid,
    connectionId,
    tradeId,
    asignadas,
    pareja: (operacion) => {
      const decision = operacion.decision;
      return bandeja.esAnulacionVigente(decision) && decision.id === decisionId && decision.annulment
        ? decision.annulment.pairTradeId
        : null;
    },
    decidir: (operacion, ahora, otra) => {
      const propio = bandeja.deshacer(operacion, { uid, ahora, decisionId });
      if (!propio.cambio || !otra) return propio;
      const deLaOtra = bandeja.deshacer(otra, { uid, ahora, decisionId });
      return deLaOtra.cambio ? { ...propio, documentoPareja: deLaOtra.documento } : propio;
    },
  });

  console.log(`[ibkrInboxHandlers][undoDecision] userId: ${uid}, connectionId: ${connectionId}, tradeId: ${tradeId}, decisionId: ${decisionId}, deshecha: ${resultado.cambio}, en pareja: ${Boolean(resultado.documentoPareja)}`);
  return { undone: resultado.cambio };
}

/**
 * HU 8.3.3 — Aplica una anulación sobre su operación original (Escenarios 1,
 * 3, 4 y 7; RN-8.3-E). La original tiene que estar entre lo leído de la misma
 * conexión y en una cuenta asignada; si no, se rechaza con `originalNoLeida`
 * (Escenario 2, DT-4, DT-5). Si la anulación ya no está pendiente o la
 * original ya está anulada, no cambia nada (DT-6 de la 8.3.1).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string, tradeId: string}} payload - `tradeId`: la anulación.
 * @returns {Promise<{applied: boolean, decisionId: string|null}>}
 */
async function applyAnnulment(context, payload) {
  const uid = context.auth.uid;
  const { connectionId, tradeId } = payload || {};

  await comprobarAcceso(uid);
  const { asignadas } = await conexionUtilizable(uid, connectionId);
  idValido(tradeId, 'La operación', 'operacionRequerida');

  const id = crypto.randomUUID();
  let originalTradeId = null;
  const resultado = await aplicarDecision({
    uid,
    connectionId,
    tradeId,
    asignadas,
    pareja: (anulacion) => {
      originalTradeId = bandeja.originalQueAnula(anulacion);
      return originalTradeId;
    },
    decidir: (anulacion, ahora, original) => {
      if (!originalTradeId) return { cambio: false };
      if (!original || !asignadas.has(original.accountId)) {
        throw new HttpsError(
          'failed-precondition',
          'La operación original no está entre lo leído',
          { causa: 'originalNoLeida' },
        );
      }
      return bandeja.aplicarAnulacion(anulacion, original, { uid, ahora, id });
    },
  });

  console.log(`[ibkrInboxHandlers][applyAnnulment] userId: ${uid}, connectionId: ${connectionId}, tradeId: ${tradeId}, original: ${originalTradeId}, aplicada: ${resultado.cambio}`);
  return { applied: resultado.cambio, decisionId: resultado.cambio ? id : null };
}

/**
 * El monto de la comisión: un número finito mayor o igual a 0 (DT-5). Se
 * guarda tal cual, sin redondear (§4.13).
 *
 * @param {unknown} valor
 * @returns {number}
 */
function montoValido(valor) {
  if (typeof valor !== 'number' || !Number.isFinite(valor) || valor < 0) {
    throw entradaInvalida('Escribe un monto mayor o igual a 0', { causa: 'montoInvalido' });
  }
  return valor;
}

/**
 * Indica la comisión en la divisa de la operación, o la cambia (Escenarios 1,
 * 4 y 5; RN-8.3-D, RN-8.3.2-A, DT-6). Si la operación ya no está pendiente o
 * no tiene el motivo de comisión, no cambia nada.
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string, tradeId: string, amount: number}} payload
 * @returns {Promise<{indicated: boolean, decisionId: string|null, pending: boolean,
 *   reasons: object[], indicatedCommission: {amount: number, currency: string|null}|null}>}
 */
async function indicateCommission(context, payload) {
  const uid = context.auth.uid;
  const { connectionId, tradeId, amount } = payload || {};

  await comprobarAcceso(uid);
  const { asignadas } = await conexionUtilizable(uid, connectionId);
  idValido(tradeId, 'La operación', 'operacionRequerida');
  montoValido(amount);

  const id = crypto.randomUUID();
  const resultado = await aplicarDecision({
    uid,
    connectionId,
    tradeId,
    asignadas,
    decidir: (operacion, ahora) => bandeja.indicarComision(operacion, { amount, uid, ahora, id }),
  });

  const documento = resultado.documento || null;
  const pending = Boolean(documento) && documento.status === ESTADOS.requiereRevision;
  console.log(`[ibkrInboxHandlers][indicateCommission] userId: ${uid}, connectionId: ${connectionId}, tradeId: ${tradeId}, indicada: ${resultado.cambio}, sigue pendiente: ${pending}`);
  return {
    indicated: resultado.cambio,
    decisionId: documento && documento.decision ? documento.decision.id : null,
    pending,
    reasons: documento ? documento.reasons : [],
    indicatedCommission: documento
      ? { amount: documento.indicatedCommission.amount, currency: documento.indicatedCommission.currency }
      : null,
  };
}

module.exports = {
  listInbox,
  discardTrade,
  undoDecision,
  indicateCommission,
  applyAnnulment,
};
