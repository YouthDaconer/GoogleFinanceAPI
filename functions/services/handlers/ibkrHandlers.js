/**
 * HU 8.1 — Conectar, renovar, reasignar y desconectar una cuenta de IBKR.
 *
 * Ninguna acción lee, registra ni modifica operaciones, activos o saldos
 * (RN-8.1-I): la conexión solo queda lista, validada y segura.
 *
 * Orden de las comprobaciones, para que un rechazo nunca llegue a IBKR
 * (QA-22, QA-25): sesión (router) → lista de autorizados (RN-8.1-K) → plan
 * (RN-8.1-J) → entrada → IBKR.
 *
 * Flujo:
 * - `validateConnection` consulta a IBKR y, si la consulta sirve, guarda una
 *   validación pendiente con el *token* cifrado. El *token* no vuelve al
 *   navegador: Guardar solo recibe el `validationId` (RN-8.1-F).
 * - `saveConnection` aplica la validación: conexión nueva (su id es el de la
 *   validación, así que guardar dos veces crea una sola, QA-27) o renovación.
 * - `updateAssignments` usa las cuentas guardadas, sin consultar a IBKR (QA-18).
 * - `disconnect` borra la conexión y su secreto; solo exige ser el dueño, así
 *   que también se puede en pausa por plan (Escenario 12).
 *
 * @module services/handlers/ibkrHandlers
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T8)
 */

const { HttpsError } = require('firebase-functions/v2/https');
const admin = require('../firebaseAdmin');
const { validateFeatureAccess } = require('../helpers/subscriptionValidator');
const { comprobarAutorizacion } = require('../ibkr/ibkrAccess');
const repo = require('../ibkr/ibkrConnectionsRepository');
const reglas = require('../ibkr/ibkrConnectionRules');
const flex = require('../ibkr/ibkrFlexClient');
const { leerInformeDeValidacion } = require('../ibkr/ibkrFlexReport');
const presupuesto = require('../ibkr/ibkrRequestBudget');
const boveda = require('../ibkr/ibkrTokenVault');
const config = require('../ibkr/ibkrConfig');
const { ultimos4, ocultarToken } = require('../ibkr/ibkrRedaction');

/** Los *tokens* Flex son alfanuméricos; el tope solo evita cuerpos absurdos. */
const FORMATO_TOKEN = /^[A-Za-z0-9]{8,200}$/;
/** El número de consulta Flex es numérico. */
const FORMATO_CONSULTA = /^\d{1,12}$/;

/**
 * Autorizado y con plan. `disconnect` no pasa por aquí.
 *
 * @param {string} uid
 */
async function comprobarAcceso(uid) {
  await comprobarAutorizacion(uid);
  await validateFeatureAccess(uid, 'hasBrokerSync');
}

/**
 * Un rechazo de IBKR como `HttpsError`, con la causa para que la pantalla
 * muestre su mensaje y qué hacer (RN-8.1-D).
 *
 * @param {flex.IbkrFlexError} error
 * @returns {HttpsError}
 */
function errorDeIbkr(error) {
  const esperar = config.CAUSAS_ESPERAR.includes(error.causa);
  return new HttpsError(
    esperar ? 'unavailable' : 'failed-precondition',
    config.MENSAJES_POR_CAUSA[error.causa] || config.MENSAJES_POR_CAUSA.ibkrNoDisponible,
    { causa: error.causa, codigoIbkr: error.codigoIbkr },
  );
}

/**
 * @param {string} mensaje
 * @param {object} detalles
 * @returns {HttpsError}
 */
function entradaInvalida(mensaje, detalles) {
  return new HttpsError('invalid-argument', mensaje, detalles);
}

/**
 * @param {Array<{accountId: string}>} actuales
 * @param {string[]} nuevas
 * @returns {boolean}
 */
function mismasCuentas(actuales, nuevas) {
  const antes = (actuales || []).map((cuenta) => cuenta.accountId).sort();
  const despues = [...nuevas].sort();
  return antes.length === despues.length && antes.every((cuenta, i) => cuenta === despues[i]);
}

/**
 * Valida el *token* y la consulta contra IBKR (Escenarios 1 a 4 y 8).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{token: string, queryId: string, expiresOn: string, connectionId?: string}} payload
 *   `connectionId` solo al renovar.
 * @returns {Promise<{
 *   validationId: string|null,
 *   accounts: string[],
 *   missing: Array<{tipo: string, nombre: string}>,
 *   warnings: string[],
 *   removedAssignments?: Array<{accountId: string, portfolioAccountId: string}>,
 *   keptAssignments?: Array<{accountId: string, portfolioAccountId: string|null}>,
 *   accountsChanged?: boolean,
 * }>} Sin `validationId` cuando a la consulta le falta algo: no se puede guardar.
 */
async function validateConnection(context, payload) {
  const uid = context.auth.uid;
  const { token, queryId, expiresOn, connectionId = null } = payload || {};

  await comprobarAcceso(uid);

  const tokenLimpio = typeof token === 'string' ? token.trim() : '';
  const consulta = ['string', 'number'].includes(typeof queryId) ? String(queryId).trim() : '';
  if (!FORMATO_TOKEN.test(tokenLimpio)) {
    throw entradaInvalida('El token de IBKR es obligatorio y solo tiene letras y números', { causa: 'tokenRequerido' });
  }
  if (!FORMATO_CONSULTA.test(consulta)) {
    throw entradaInvalida('El número de consulta es obligatorio y numérico', { causa: 'consultaRequerida' });
  }
  const motivo = reglas.motivoDeVencimientoInvalido(expiresOn, reglas.hoyEnZona());
  if (motivo) {
    throw entradaInvalida(motivo, { causa: 'vencimientoInvalido' });
  }

  let conexionActual = null;
  if (connectionId !== null) {
    conexionActual = (await repo.leerConexiones(uid))[connectionId] || null;
    if (!conexionActual) {
      throw new HttpsError('not-found', 'La conexión no existe');
    }
  }

  try {
    await repo.purgarValidacionesVencidas(uid, Date.now(), config.VALIDEZ_VALIDACION_MS);
  } catch (error) {
    console.warn(`[ibkrHandlers][validateConnection] No se pudieron purgar validaciones vencidas: ${error.message}`);
  }

  const tokenHash = presupuesto.hashDeToken(tokenLimpio);
  let respuesta;
  try {
    respuesta = await flex.obtenerInforme({
      token: tokenLimpio,
      queryId: consulta,
      reservar: () => presupuesto.reservarPeticion(tokenHash),
    });
  } catch (error) {
    if (error instanceof flex.IbkrFlexError) {
      console.warn(`[ibkrHandlers][validateConnection] userId: ${uid}, IBKR rechazó: ${error.causa} (${error.codigoIbkr ?? '-'})${error.detalle ? ` [${error.detalle}]` : ''}`);
      throw errorDeIbkr(error);
    }
    console.error(`[ibkrHandlers][validateConnection] userId: ${uid}, error inesperado: ${ocultarToken(error && error.message, tokenLimpio)}`);
    throw new HttpsError('internal', 'No se pudo validar la conexión con IBKR');
  }

  const leido = respuesta.formato === 'xml'
    ? leerInformeDeValidacion(respuesta.contenido)
    : { cuentas: [], faltantes: [{ tipo: 'formato', nombre: 'XML' }], tieneOpenPositions: false, sinOperaciones: false };

  const avisos = [];
  if (respuesta.formato === 'xml' && !leido.tieneOpenPositions) avisos.push('sinOpenPositions');
  if (leido.sinOperaciones) avisos.push('camposSinComprobar');

  const resultado = { accounts: leido.cuentas, missing: leido.faltantes, warnings: avisos };
  if (conexionActual) {
    resultado.removedAssignments = reglas.asignacionesQueSePierden(conexionActual.accounts, leido.cuentas);
    resultado.keptAssignments = reglas.conservarAsignaciones(conexionActual.accounts, leido.cuentas);
    resultado.accountsChanged = !mismasCuentas(conexionActual.accounts, leido.cuentas);
  }

  if (leido.faltantes.length > 0) {
    console.log(`[ibkrHandlers][validateConnection] userId: ${uid}, faltan: ${leido.faltantes.map((f) => f.nombre).join(', ')}`);
    return { validationId: null, ...resultado };
  }

  const { tokenCiphertext, kmsKey } = await boveda.cifrarToken(tokenLimpio);
  const ref = repo.refValidacion();
  await ref.set({
    userId: uid,
    connectionId,
    queryId: consulta,
    expiresOn,
    tokenCiphertext,
    kmsKey,
    tokenLast4: ultimos4(tokenLimpio),
    accounts: leido.cuentas,
    openPositionsIncluded: leido.tieneOpenPositions,
    createdAt: new Date().toISOString(),
  });

  console.log(`[ibkrHandlers][validateConnection] userId: ${uid}, cuentas: ${leido.cuentas.length}, renovación: ${Boolean(connectionId)}`);
  return { validationId: ref.id, ...resultado };
}

/**
 * Guarda una conexión nueva o la renovación de una existente (Escenarios 1, 5 y 8).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{validationId: string, assignments?: Array<{accountId: string, portfolioAccountId: string|null}>,
 *   confirmRemovedAssignments?: boolean}} payload
 *   En una renovación, sin `assignments` se conservan las que siguen en la consulta.
 * @returns {Promise<{connectionId: string, renewed: boolean, alreadySaved?: boolean}>}
 */
async function saveConnection(context, payload) {
  const uid = context.auth.uid;
  const { validationId, assignments, confirmRemovedAssignments = false } = payload || {};

  await comprobarAcceso(uid);

  if (typeof validationId !== 'string' || !validationId) {
    throw entradaInvalida('Falta la validación de la conexión', { causa: 'validacionRequerida' });
  }

  const activas = await repo.cuentasDePortafolioActivas(uid);
  const db = admin.firestore();
  const refValidacion = repo.refValidacion(validationId);
  const refConexiones = repo.refConexiones(uid);

  const resultado = await db.runTransaction(async (tx) => {
    const [validacionSnap, conexionesSnap] = await Promise.all([tx.get(refValidacion), tx.get(refConexiones)]);
    const conexiones = repo.conexionesDe(conexionesSnap);
    const validacion = validacionSnap.exists ? validacionSnap.data() : null;

    if (!validacion || validacion.userId !== uid) {
      // QA-27: el segundo clic llega cuando la validación ya se consumió.
      if (conexiones[validationId]) {
        return { connectionId: validationId, renewed: false, alreadySaved: true };
      }
      throw new HttpsError('failed-precondition', 'La validación venció. Vuelve a validar.', { causa: 'validacionVencida' });
    }

    if (Date.now() - Date.parse(validacion.createdAt) > config.VALIDEZ_VALIDACION_MS) {
      tx.delete(refValidacion);
      return { vencida: true };
    }

    const esRenovacion = Boolean(validacion.connectionId);
    const connectionId = esRenovacion ? validacion.connectionId : validationId;
    const actual = conexiones[connectionId] || null;
    let propuestas = assignments;

    if (esRenovacion) {
      if (!actual) {
        throw new HttpsError('not-found', 'La conexión que querías renovar ya no existe');
      }
      const perdidas = reglas.asignacionesQueSePierden(actual.accounts, validacion.accounts);
      if (perdidas.length > 0 && confirmRemovedAssignments !== true) {
        throw new HttpsError(
          'failed-precondition',
          'Hay cuentas asignadas que ya no vienen en la consulta. Confirma que quieres quitarlas.',
          { causa: 'asignacionesPorConfirmar', removedAssignments: perdidas },
        );
      }
      if (propuestas === undefined) {
        propuestas = reglas.conservarAsignaciones(actual.accounts, validacion.accounts);
      }
    }

    const otrasConexiones = Object.entries(conexiones)
      .filter(([id]) => id !== connectionId)
      .map(([, conexion]) => conexion);
    const { errores, cuentas } = reglas.validarAsignaciones({
      cuentasIbkr: validacion.accounts,
      asignaciones: propuestas,
      cuentasDePortafolioActivas: activas,
      otrasConexiones,
    });
    if (errores.length > 0) {
      throw entradaInvalida(errores[0], { causa: 'asignacionInvalida', errores });
    }

    const ahora = new Date().toISOString();
    const conexion = {
      queryId: validacion.queryId,
      tokenLast4: validacion.tokenLast4,
      expiresOn: validacion.expiresOn,
      accounts: cuentas,
      openPositionsIncluded: validacion.openPositionsIncluded,
      createdAt: (actual && actual.createdAt) || ahora,
      updatedAt: ahora,
      lastValidatedAt: validacion.createdAt,
    };

    tx.set(refConexiones, { userId: uid, connections: { ...conexiones, [connectionId]: conexion } });
    // Al renovar, el token anterior se reemplaza y deja de estar guardado (RN-8.1-F).
    tx.set(repo.refSecreto(connectionId), {
      userId: uid,
      tokenCiphertext: validacion.tokenCiphertext,
      kmsKey: validacion.kmsKey,
      updatedAt: ahora,
    });
    tx.delete(refValidacion);

    return { connectionId, renewed: esRenovacion };
  });

  if (resultado.vencida) {
    throw new HttpsError('failed-precondition', 'La validación venció. Vuelve a validar.', { causa: 'validacionVencida' });
  }

  console.log(`[ibkrHandlers][saveConnection] userId: ${uid}, connectionId: ${resultado.connectionId}, renovación: ${resultado.renewed}`);
  return resultado;
}

/**
 * Cambia las asignaciones de una conexión con las cuentas de su última
 * validación, sin consultar a IBKR (QA-18, RN-8.1-G).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string, assignments: Array<{accountId: string, portfolioAccountId: string|null}>}} payload
 * @returns {Promise<{connectionId: string}>}
 */
async function updateAssignments(context, payload) {
  const uid = context.auth.uid;
  const { connectionId, assignments } = payload || {};

  await comprobarAcceso(uid);

  if (typeof connectionId !== 'string' || !connectionId) {
    throw entradaInvalida('Falta la conexión', { causa: 'conexionRequerida' });
  }

  const activas = await repo.cuentasDePortafolioActivas(uid);
  const refConexiones = repo.refConexiones(uid);

  await admin.firestore().runTransaction(async (tx) => {
    const conexiones = repo.conexionesDe(await tx.get(refConexiones));
    const actual = conexiones[connectionId];
    if (!actual) {
      throw new HttpsError('not-found', 'La conexión no existe');
    }

    const otrasConexiones = Object.entries(conexiones)
      .filter(([id]) => id !== connectionId)
      .map(([, conexion]) => conexion);
    const { errores, cuentas } = reglas.validarAsignaciones({
      cuentasIbkr: (actual.accounts || []).map((cuenta) => cuenta.accountId),
      asignaciones: assignments,
      cuentasDePortafolioActivas: activas,
      otrasConexiones,
    });
    if (errores.length > 0) {
      throw entradaInvalida(errores[0], { causa: 'asignacionInvalida', errores });
    }

    tx.set(refConexiones, {
      userId: uid,
      connections: { ...conexiones, [connectionId]: { ...actual, accounts: cuentas, updatedAt: new Date().toISOString() } },
    });
  });

  console.log(`[ibkrHandlers][updateAssignments] userId: ${uid}, connectionId: ${connectionId}`);
  return { connectionId };
}

/**
 * Desconecta: borra la conexión y su *token* cifrado (Escenario 9). El
 * historial no se toca (RN-8.1-I). Idempotente.
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string}} payload
 * @returns {Promise<{connectionId: string, disconnected: boolean}>}
 */
async function disconnect(context, payload) {
  const uid = context.auth.uid;
  const { connectionId } = payload || {};

  if (typeof connectionId !== 'string' || !connectionId) {
    throw entradaInvalida('Falta la conexión', { causa: 'conexionRequerida' });
  }

  const refConexiones = repo.refConexiones(uid);
  const desconectada = await admin.firestore().runTransaction(async (tx) => {
    const conexiones = repo.conexionesDe(await tx.get(refConexiones));
    // Solo se busca en el documento del propio usuario: una conexión ajena no
    // existe para él (QA-13).
    if (!conexiones[connectionId]) return false;

    const restantes = { ...conexiones };
    delete restantes[connectionId];
    tx.set(refConexiones, { userId: uid, connections: restantes });
    tx.delete(repo.refSecreto(connectionId));
    return true;
  });

  console.log(`[ibkrHandlers][disconnect] userId: ${uid}, connectionId: ${connectionId}, desconectada: ${desconectada}`);
  return { connectionId, disconnected: desconectada };
}

module.exports = {
  validateConnection,
  saveConnection,
  updateAssignments,
  disconnect,
};
