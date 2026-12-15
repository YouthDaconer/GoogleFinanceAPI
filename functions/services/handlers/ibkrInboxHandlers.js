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
    const aFila = (operacion) => bandeja.filaDeLaBandeja(operacion, {
      connectionId,
      tokenLast4: conexion.tokenLast4 || null,
      portfolioAccountId: asignadas.get(operacion.accountId),
    });
    // Las cuentas que dejaron de estar asignadas se ocultan (Escenario 11).
    pending.push(...pendientes.filter((operacion) => asignadas.has(operacion.accountId)).map(aFila));
    resolved.push(...resueltas.filter((operacion) => asignadas.has(operacion.accountId)).map(aFila));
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
 * @param {object} params
 * @param {string} params.uid
 * @param {string} params.connectionId
 * @param {string} params.tradeId
 * @param {Map<string, string>} params.asignadas
 * @param {(operacion: object, ahora: string) => {cambio: boolean, documento?: object}} params.decidir
 * @returns {Promise<{cambio: boolean, documento?: object}>}
 */
async function aplicarDecision({ uid, connectionId, tradeId, asignadas, decidir }) {
  const refLectura = lecturasRepo.refLectura(connectionId);
  const refOperacion = lecturasRepo.refOperaciones(connectionId).doc(lecturasRepo.idDeOperacion(tradeId));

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

    const resultado = decidir(operacion, new Date().toISOString());
    if (!resultado.cambio) return resultado;

    const guardada = { ...operacion, ...resultado.documento };
    tx.set(refOperacion, guardada);
    // Con el estado guardado, no el del cambio: un cambio sin `status` no
    // mueve el contador.
    const cambio = bandeja.cambioDePendientes(operacion.status, guardada.status);
    if (cambio !== 0) {
      // Solo el contador: el resto de la lectura es del worker.
      tx.update(refLectura, {
        pendingByAccount: bandeja.ajustarPendientes(lectura.pendingByAccount, operacion.accountId, cambio),
      });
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
    decidir: (operacion, ahora) => bandeja.deshacer(operacion, { uid, ahora, decisionId }),
  });

  console.log(`[ibkrInboxHandlers][undoDecision] userId: ${uid}, connectionId: ${connectionId}, tradeId: ${tradeId}, decisionId: ${decisionId}, deshecha: ${resultado.cambio}`);
  return { undone: resultado.cambio };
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
};
