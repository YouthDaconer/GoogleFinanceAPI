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
 * HU 8.2.1 — leer y ver las operaciones de IBKR:
 * - `startRead` pone en cola una lectura y responde al instante; la corre
 *   `ibkrReadWorker` (DT-1). Solo una a la vez por conexión (RN-8.2.1-B).
 * - `listReadTrades` sirve lo leído por páginas, solo de las cuentas asignadas
 *   ahora (RN-8.2-A, DT-4).
 * - Las dos exigen la conexión activa o por vencer (RN-8.2-J).
 * - `disconnect` borra también lo leído (Escenario 10).
 *
 * HU 8.2.2 — `listReadTrades` devuelve el estado y los motivos de cada
 * operación, filtra por estado y por cuenta de IBKR, y en la primera página
 * trae el resumen por estado sin filtros (RN-8.2.2-C).
 *
 * HU 8.2.3 — `startRead` acepta hasta cuatro años y deja la lectura con sus
 * tramos; el *worker* los corre uno por uno (RN-8.2-B, RN-8.2-C).
 *
 * @module services/handlers/ibkrHandlers
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T8)
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T7)
 * @see platform-docs/stories/8.2.2-operaciones-no-utilizables-ibkr/refinamiento.md (T4)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T8)
 */

const crypto = require('crypto');
const { HttpsError } = require('firebase-functions/v2/https');
const admin = require('../firebaseAdmin');
const { validateFeatureAccess } = require('../helpers/subscriptionValidator');
const { comprobarAutorizacion } = require('../ibkr/ibkrAccess');
const repo = require('../ibkr/ibkrConnectionsRepository');
const lecturasRepo = require('../ibkr/ibkrReadsRepository');
const reglas = require('../ibkr/ibkrConnectionRules');
const flex = require('../ibkr/ibkrFlexClient');
const { leerInformeDeValidacion } = require('../ibkr/ibkrFlexReport');
const presupuesto = require('../ibkr/ibkrRequestBudget');
const boveda = require('../ibkr/ibkrTokenVault');
const config = require('../ibkr/ibkrConfig');
const { ultimos4, ocultarToken } = require('../ibkr/ibkrRedaction');
const { ESTADOS, clasificacionDe } = require('../ibkr/ibkrTradeClassification');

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
    // HU 8.2.1: la conexión se arma de nuevo, así que renovar limpia el rechazo
    // del token (DT-5) y las cuentas nuevas, que ya vienen en la validación.
    // Lo leído no se toca (RN-8.2-K).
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
    // HU 8.2.1 (RN-8.2.1-E): las cuentas nuevas de la última lectura también
    // se pueden asignar. Al guardar, el usuario ya decidió sobre ellas (asignada
    // o «no sincronizar») y el aviso desaparece.
    const conocidas = (actual.accounts || []).map((cuenta) => cuenta.accountId);
    const nuevas = (actual.newAccounts || []).filter((cuenta) => !conocidas.includes(cuenta));
    const { errores, cuentas } = reglas.validarAsignaciones({
      cuentasIbkr: [...conocidas, ...nuevas],
      asignaciones: assignments,
      cuentasDePortafolioActivas: activas,
      otrasConexiones,
    });
    if (errores.length > 0) {
      throw entradaInvalida(errores[0], { causa: 'asignacionInvalida', errores });
    }

    tx.set(refConexiones, {
      userId: uid,
      connections: {
        ...conexiones,
        [connectionId]: { ...actual, accounts: cuentas, newAccounts: [], updatedAt: new Date().toISOString() },
      },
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

  // HU 8.2.1 (Escenario 10): lo leído se borra con la conexión. Si un intento
  // anterior borró la conexión y no alcanzó a borrar lo leído, se termina aquí,
  // siempre que la lectura sea del mismo usuario.
  const lectura = await lecturasRepo.refLectura(connectionId).get();
  if (desconectada || (lectura.exists && lectura.data().userId === uid)) {
    await lecturasRepo.borrarLecturas(connectionId);
  }

  console.log(`[ibkrHandlers][disconnect] userId: ${uid}, connectionId: ${connectionId}, desconectada: ${desconectada}`);
  return { connectionId, disconnected: desconectada };
}

/**
 * La conexión del usuario, si es utilizable para leer o ver (RN-8.2-J), con
 * las cuentas de IBKR asignadas ahora a una cuenta de portafolio activa.
 *
 * @param {string} uid
 * @param {unknown} connectionId
 * @returns {Promise<{conexion: object, asignadas: Map<string, string>}>}
 *   `asignadas`: cuenta de IBKR → cuenta de portafolio.
 */
async function conexionUtilizable(uid, connectionId) {
  if (typeof connectionId !== 'string' || !connectionId) {
    throw entradaInvalida('Falta la conexión', { causa: 'conexionRequerida' });
  }
  // Solo se busca en el documento del propio usuario: una conexión ajena no
  // existe para él (Escenario 9).
  const conexion = (await repo.leerConexiones(uid))[connectionId];
  if (!conexion) {
    throw new HttpsError('not-found', 'La conexión no existe');
  }
  const activas = await repo.cuentasDePortafolioActivas(uid);
  const estado = reglas.estadoDeConexion(conexion, { hoy: reglas.hoyEnZona(), cuentasActivas: activas });
  if (!reglas.esUtilizable(estado)) {
    throw new HttpsError(
      'failed-precondition',
      'La conexión no se puede usar para leer operaciones en su estado actual',
      { causa: 'conexionNoUtilizable', estado },
    );
  }
  const asignadas = new Map((conexion.accounts || [])
    .filter((cuenta) => cuenta.portfolioAccountId && activas.has(cuenta.portfolioAccountId))
    .map((cuenta) => [cuenta.accountId, cuenta.portfolioAccountId]));
  return { conexion, asignadas };
}

/**
 * Pone en cola una lectura de operaciones (Escenarios 1, 3, 7 y 8). La corre
 * `ibkrReadWorker`, un tramo por invocación; esta acción responde al instante.
 *
 * HU 8.2.3: la lectura llega hasta ayer (`to`), fijado aquí para que todos los
 * tramos lean el mismo periodo, y lleva su progreso: `chunkIndex`,
 * `chunkCount`, `readUntil`, `count` y `heartbeatAt` (RN-8.2-H).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string, from: string}} payload - `from`: `YYYY-MM-DD`.
 * @returns {Promise<{readId: string}>}
 */
async function startRead(context, payload) {
  const uid = context.auth.uid;
  const { connectionId, from } = payload || {};

  await comprobarAcceso(uid);
  await conexionUtilizable(uid, connectionId);

  const hoy = reglas.hoyEnZona();
  const motivo = reglas.motivoDeFechaDesdeInvalida(from, hoy);
  if (motivo) {
    throw entradaInvalida(motivo, { causa: 'fechaDesdeInvalida' });
  }
  const to = reglas.ultimoDiaPublicado(hoy);
  const chunkCount = reglas.tramosDeLectura(from, to).length;

  const ref = lecturasRepo.refLectura(connectionId);
  const readId = crypto.randomUUID();
  await admin.firestore().runTransaction(async (tx) => {
    const snapshot = await tx.get(ref);
    const actual = snapshot.exists ? snapshot.data() : null;
    if (reglas.lecturaEnCurso(actual, Date.now())) {
      throw new HttpsError(
        'failed-precondition',
        'Ya hay una lectura en curso para esta conexión. Espera a que termine.',
        { causa: 'lecturaEnCurso' },
      );
    }
    // Se conservan la última lectura buena, su resumen y las cuentas de la
    // consulta: una lectura que falle no las borra (RN-8.2.1-D).
    const ahora = new Date().toISOString();
    tx.set(ref, {
      lastSuccess: null,
      accountsInQuery: [],
      summary: null,
      ...(actual || {}),
      userId: uid,
      connectionId,
      readId,
      status: 'enCola',
      from,
      to,
      chunkIndex: 0,
      chunkCount,
      readUntil: null,
      count: 0,
      requestedAt: ahora,
      heartbeatAt: ahora,
      startedAt: null,
      finishedAt: null,
      error: null,
    });
  });

  console.log(`[ibkrHandlers][startRead] userId: ${uid}, connectionId: ${connectionId}, readId: ${readId}, del ${from} al ${to} en ${chunkCount} tramos`);
  return { readId };
}

/** Tope de operaciones por página que puede pedir el navegador. */
const PAGINA_MAXIMA = 100;

/** Largo máximo de una cuenta de IBKR en el filtro (las reales tienen 8 o 9). */
const CUENTA_MAXIMA = 20;

/**
 * Valida los filtros de la vista (HU 8.2.2, Escenario 4).
 *
 * @param {unknown} status
 * @param {unknown} accountId
 * @returns {{estado: string|null, cuenta: string|null}}
 */
function filtrosDeLaVista(status, accountId) {
  const estado = status ?? null;
  if (estado !== null && !Object.values(ESTADOS).includes(estado)) {
    throw entradaInvalida('El filtro de estado no es válido', { causa: 'filtroInvalido' });
  }
  const cuenta = accountId ?? null;
  if (cuenta !== null && (typeof cuenta !== 'string' || !cuenta || cuenta.length > CUENTA_MAXIMA)) {
    throw entradaInvalida('El filtro de cuenta no es válido', { causa: 'filtroInvalido' });
  }
  return { estado, cuenta };
}

/**
 * Las operaciones leídas de una conexión, las más recientes primero y por
 * páginas (Escenarios 1, 8, 9 y 12, RN-8.2-A).
 *
 * HU 8.2.2: cada operación sale con su estado y sus motivos (la guardada o,
 * si se leyó antes de esta HU, la calculada al vuelo, DT-1). `status` y
 * `accountId` filtran la lista y se combinan; una cuenta que no está asignada
 * da una lista vacía. El resumen no depende de los filtros (RN-8.2.2-C).
 *
 * @param {{auth: {uid: string}}} context
 * @param {{connectionId: string, cursor?: string|null, pageSize?: number,
 *   status?: string|null, accountId?: string|null}} payload
 * @returns {Promise<{trades: object[], nextCursor: string|null, total?: number,
 *   summary?: {total: number, lista: number, requiereRevision: number, noCompatible: number}}>}
 *   `total` y `summary` solo en la primera página.
 */
async function listReadTrades(context, payload) {
  const uid = context.auth.uid;
  const {
    connectionId, cursor = null, pageSize = config.TAMANO_PAGINA, status, accountId,
  } = payload || {};

  await comprobarAcceso(uid);
  const { asignadas } = await conexionUtilizable(uid, connectionId);

  if (cursor !== null && (typeof cursor !== 'string' || cursor.length > 100)) {
    throw entradaInvalida('El cursor de la página no es válido', { causa: 'cursorInvalido' });
  }
  if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > PAGINA_MAXIMA) {
    throw entradaInvalida(`El tamaño de página debe estar entre 1 y ${PAGINA_MAXIMA}`, { causa: 'paginaInvalida' });
  }
  const { estado, cuenta } = filtrosDeLaVista(status, accountId);

  const cuentas = [...asignadas.keys()];
  // Una cuenta que ya no está asignada no muestra nada (QA-05).
  const cuentasDeLaLista = cuenta === null ? cuentas : cuentas.filter((id) => id === cuenta);
  const filtro = estado === null ? null : (operacion) => clasificacionDe(operacion).status === estado;
  const pagina = await lecturasRepo.paginaDeOperaciones(
    connectionId,
    cuentasDeLaLista,
    { cursor, limite: pageSize, filtro },
  );
  const trades = pagina.operaciones.map((operacion) => {
    const { sortKey, lastReadAt, ...datos } = operacion;
    return {
      ...datos,
      ...clasificacionDe(operacion),
      portfolioAccountId: asignadas.get(operacion.accountId) || null,
    };
  });

  const resultado = { trades, nextCursor: pagina.siguiente };
  if (cursor === null) {
    resultado.summary = await lecturasRepo.resumenDeOperaciones(connectionId, cuentas);
    resultado.total = resultado.summary.total;
  }
  return resultado;
}

module.exports = {
  // HU 8.3.1: las acciones de la bandeja (`ibkrInboxHandlers`) comprueban lo mismo.
  comprobarAcceso,
  conexionUtilizable,
  entradaInvalida,
  validateConnection,
  saveConnection,
  updateAssignments,
  disconnect,
  startRead,
  listReadTrades,
};
