/**
 * HU 8.1 — Publicación controlada de la integración (RN-8.1-K).
 *
 * Mientras no estén publicados los cortes que leen y registran operaciones,
 * solo los usuarios de la lista pueden conectar. La lista vive en Firestore,
 * en `featureRollouts/brokerSync`, y no en el código: el repositorio de
 * funciones es público.
 *
 * DT-4 (aprobada por el PO, 2026-12-10):
 * - el documento no existe → abierta a todos los Pro y Lifetime («retirar la
 *   lista» es borrar el documento);
 * - existe sin una lista válida → cerrada;
 * - falla la lectura → cerrada (el error sube y el router responde `internal`).
 *
 * Mismo patrón que `dataRetentionPolicies/config` (`retentionService.leerConfig`).
 *
 * HU 8.2.3 (DT-8): `tienePlan` deja comprobar el plan desde el *worker*, que
 * no pasa por la callable. Es la misma regla de `validateFeatureAccess`.
 *
 * @module services/ibkr/ibkrAccess
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T5)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T6, DT-8)
 */

const { HttpsError } = require('firebase-functions/v2/https');
const admin = require('../firebaseAdmin');
const { effectiveFeaturesOf } = require('../helpers/subscriptionValidator');

const COLECCION = 'featureRollouts';
const DOCUMENTO = 'brokerSync';

/**
 * @param {string} uid
 * @returns {Promise<boolean>}
 */
async function estaAutorizado(uid) {
  const snapshot = await admin.firestore().collection(COLECCION).doc(DOCUMENTO).get();
  if (!snapshot.exists) return true;
  const lista = snapshot.data().allowedUids;
  return Array.isArray(lista) && lista.includes(uid);
}

/**
 * @param {string} uid
 * @throws {HttpsError} `permission-denied` con `{causa: 'noAutorizado'}`.
 */
async function comprobarAutorizacion(uid) {
  if (!(await estaAutorizado(uid))) {
    throw new HttpsError(
      'permission-denied',
      'La integración con Interactive Brokers aún no está disponible para tu cuenta',
      { causa: 'noAutorizado' },
    );
  }
}

/**
 * ¿El plan vigente del usuario incluye la integración? (RN-8.1-J)
 *
 * @param {string} uid
 * @returns {Promise<boolean>}
 */
async function tienePlan(uid) {
  const snapshot = await admin.firestore().collection('userData').doc(uid).get();
  const funciones = await effectiveFeaturesOf(snapshot.exists ? snapshot.data().subscription : undefined);
  return Boolean(funciones && funciones.hasBrokerSync);
}

module.exports = { COLECCION, DOCUMENTO, estaAutorizado, comprobarAutorizacion, tienePlan };
