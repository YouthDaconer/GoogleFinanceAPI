/**
 * HU 8.1 — Router de operaciones de la conexión con Interactive Brokers.
 *
 * Mismo patrón que `copilotOperations`: un `onCall` fino que autentica, limita
 * por acción y delega en `services/handlers/ibkrHandlers.js`.
 *
 * `timeoutSeconds: 120` porque validar puede esperar hasta 60 s a que IBKR
 * genere el informe (RN-8.1-D, código 1019). `maxInstances: 5` para no sumar
 * CPU a la cuota regional de Cloud Run (DT-6): la usan muy pocos usuarios.
 *
 * HU 8.2.1 suma `startRead` (pone en cola una lectura; la corre
 * `ibkrReadWorker`) y `listReadTrades` (lo leído, por páginas).
 *
 * HU 8.3.1 suma la Bandeja de operaciones: `listInbox`, `discardTrade` y
 * `undoDecision` (`services/handlers/ibkrInboxHandlers.js`). HU 8.3.2 suma
 * `indicateCommission` y HU 8.3.3 `applyAnnulment`.
 *
 * @module services/unified/ibkrOperations
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T7)
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T8)
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/refinamiento.md (T5)
 * @see platform-docs/stories/8.3.2-indicar-comision-divisa/refinamiento.md (T3)
 * @see platform-docs/stories/8.3.3-aplicar-anulacion-ibkr/refinamiento.md (T5)
 */

const { onCall, HttpsError } = require('firebase-functions/v2/https');
const { defineSecret } = require('firebase-functions/params');
const { rateLimiter } = require('../../utils/rateLimiter');
const { getRateLimitConfig } = require('../../config/rateLimits');
const ibkrHandlers = require('../handlers/ibkrHandlers');
const ibkrInboxHandlers = require('../handlers/ibkrInboxHandlers');

/**
 * DT-7: las peticiones a IBKR salen por el relevo de la API de AWS, que solo
 * atiende al sistema (`x-service-token`).
 */
const cfServiceToken = defineSecret('CF_SERVICE_TOKEN');

const FUNCTION_CONFIG = {
  cors: true,
  secrets: [cfServiceToken],
  memory: '256MiB',
  timeoutSeconds: 120,
  maxInstances: 5,
  minInstances: 0,
};

const ACTION_HANDLERS = {
  validateConnection: ibkrHandlers.validateConnection,
  saveConnection: ibkrHandlers.saveConnection,
  updateAssignments: ibkrHandlers.updateAssignments,
  disconnect: ibkrHandlers.disconnect,
  startRead: ibkrHandlers.startRead,
  listReadTrades: ibkrHandlers.listReadTrades,
  listInbox: ibkrInboxHandlers.listInbox,
  discardTrade: ibkrInboxHandlers.discardTrade,
  undoDecision: ibkrInboxHandlers.undoDecision,
  indicateCommission: ibkrInboxHandlers.indicateCommission,
  applyAnnulment: ibkrInboxHandlers.applyAnnulment,
};

const VALID_ACTIONS = Object.keys(ACTION_HANDLERS);

/**
 * El mapa de límites es plano y lo comparten todos los routers, así que cada
 * acción usa una clave propia de IBKR: un `disconnect` de otro dominio no debe
 * heredar este límite ni al revés.
 */
const RATE_LIMIT_KEYS = {
  validateConnection: 'ibkrValidateConnection',
  saveConnection: 'ibkrSaveConnection',
  updateAssignments: 'ibkrUpdateAssignments',
  disconnect: 'ibkrDisconnect',
  startRead: 'ibkrStartRead',
  listReadTrades: 'ibkrListReadTrades',
  listInbox: 'ibkrListInbox',
  discardTrade: 'ibkrDiscardTrade',
  undoDecision: 'ibkrUndoDecision',
  indicateCommission: 'ibkrIndicateCommission',
  applyAnnulment: 'ibkrApplyAnnulment',
};

const ibkrOperations = onCall(FUNCTION_CONFIG, async (request) => {
  const { auth, data } = request;

  if (!auth) {
    throw new HttpsError('unauthenticated', 'Autenticación requerida');
  }

  const { action, payload } = data || {};

  if (!action || typeof action !== 'string') {
    throw new HttpsError('invalid-argument', 'Se requiere especificar una acción');
  }

  const handler = ACTION_HANDLERS[action];
  if (!handler) {
    throw new HttpsError(
      'invalid-argument',
      `Acción no válida: ${action}. Acciones permitidas: ${VALID_ACTIONS.join(', ')}`,
    );
  }

  const rateLimitKey = `ibkrOperations:${action}`;
  try {
    await rateLimiter.checkLimit(auth.uid, rateLimitKey, getRateLimitConfig(RATE_LIMIT_KEYS[action]));
  } catch (rateLimitError) {
    if (rateLimitError.code === 'resource-exhausted') {
      console.warn(`[ibkrOperations][${action}] Rate limit excedido para: ${auth.uid}`);
      throw rateLimitError;
    }
    console.error(`[ibkrOperations][${action}] Error del rate limiter:`, rateLimitError);
  }

  try {
    return await handler({ auth, rawRequest: request.rawRequest }, payload);
  } catch (error) {
    if (error instanceof HttpsError) throw error;
    // Solo el mensaje: el objeto de error podría arrastrar el cuerpo de la
    // petición, y la petición de validar lleva el token (RN-8.1-F).
    console.error(`[ibkrOperations][${action}] Error: ${error && error.name}: ${error && error.message}`);
    throw new HttpsError('internal', 'No se pudo completar la operación con Interactive Brokers');
  }
});

module.exports = { ibkrOperations, ACTION_HANDLERS, VALID_ACTIONS, RATE_LIMIT_KEYS };
