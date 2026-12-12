/**
 * HU 8.1 — Dónde viven las conexiones con IBKR.
 *
 * | Documento                        | Contenido                                     | Cliente      |
 * |----------------------------------|-----------------------------------------------|--------------|
 * | `ibkrConnections/{uid}`          | Todas las conexiones del usuario, sin secreto | Lee el dueño |
 * | `ibkrSecrets/{connectionId}`     | El *token* cifrado de una conexión            | Sin acceso   |
 * | `ibkrValidations/{validationId}` | Una validación pendiente de guardar (30 min)  | Sin acceso   |
 *
 * Un solo documento por usuario porque la regla «una con una» es entre TODAS
 * sus conexiones (RN-8.1-E): guardar y editar son una transacción sobre ese
 * documento, y dos guardados simultáneos no pueden asignar dos veces la misma
 * cuenta. Mismo patrón que `copilotRuns/{uid}`.
 *
 * @module services/ibkr/ibkrConnectionsRepository
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T8, T9)
 */

const admin = require('../firebaseAdmin');

const CONEXIONES = 'ibkrConnections';
const SECRETOS = 'ibkrSecrets';
const VALIDACIONES = 'ibkrValidations';

function db() {
  return admin.firestore();
}

/** @param {string} uid */
function refConexiones(uid) {
  return db().collection(CONEXIONES).doc(uid);
}

/** @param {string} connectionId */
function refSecreto(connectionId) {
  return db().collection(SECRETOS).doc(connectionId);
}

/** @param {string} [validationId] - Sin id, una referencia nueva. */
function refValidacion(validationId) {
  const coleccion = db().collection(VALIDACIONES);
  return validationId ? coleccion.doc(validationId) : coleccion.doc();
}

/**
 * Las conexiones del documento, o un objeto vacío.
 *
 * @param {FirebaseFirestore.DocumentSnapshot} snapshot
 * @returns {Record<string, object>}
 */
function conexionesDe(snapshot) {
  return (snapshot.exists && snapshot.data().connections) || {};
}

/**
 * @param {string} uid
 * @returns {Promise<Record<string, object>>}
 */
async function leerConexiones(uid) {
  return conexionesDe(await refConexiones(uid).get());
}

/**
 * Ids de las cuentas de portafolio activas del usuario: las únicas que se
 * pueden asignar (Escenario 5).
 *
 * @param {string} uid
 * @returns {Promise<Set<string>>}
 */
async function cuentasDePortafolioActivas(uid) {
  const snapshot = await db().collection('portfolioAccounts').where('userId', '==', uid).get();
  return new Set(snapshot.docs.filter((doc) => doc.data().isActive !== false).map((doc) => doc.id));
}

/**
 * Borra las validaciones del usuario que ya vencieron. Se hace al validar:
 * una validación que no se guardó lleva el *token* cifrado y no debe quedarse.
 *
 * @param {string} uid
 * @param {number} ahora - ms
 * @param {number} validezMs
 * @returns {Promise<number>} Cuántas se borraron.
 */
async function purgarValidacionesVencidas(uid, ahora, validezMs) {
  const snapshot = await db().collection(VALIDACIONES).where('userId', '==', uid).get();
  const vencidas = snapshot.docs.filter((doc) => ahora - Date.parse(doc.data().createdAt) > validezMs);
  if (vencidas.length === 0) return 0;
  const batch = db().batch();
  vencidas.forEach((doc) => batch.delete(doc.ref));
  await batch.commit();
  return vencidas.length;
}

/**
 * Quita de las conexiones del usuario la asignación a una cuenta de portafolio
 * que se está eliminando (Escenario 10). Si era la única, la conexión queda
 * «sin cuentas asignadas», un estado que la pantalla deriva sola.
 *
 * @param {string} uid
 * @param {string} portfolioAccountId
 * @returns {Promise<number>} Cuántas asignaciones se quitaron.
 */
async function quitarAsignacionesDeCuenta(uid, portfolioAccountId) {
  const ref = refConexiones(uid);
  return db().runTransaction(async (tx) => {
    const snapshot = await tx.get(ref);
    const conexiones = conexionesDe(snapshot);
    const nuevas = {};
    let quitadas = 0;

    for (const [connectionId, conexion] of Object.entries(conexiones)) {
      const cuentas = (conexion.accounts || []).map((cuenta) => {
        if (cuenta.portfolioAccountId !== portfolioAccountId) return cuenta;
        quitadas += 1;
        return { ...cuenta, portfolioAccountId: null };
      });
      const cambio = cuentas.some((cuenta, i) => cuenta !== conexion.accounts[i]);
      nuevas[connectionId] = cambio
        ? { ...conexion, accounts: cuentas, updatedAt: new Date().toISOString() }
        : conexion;
    }

    if (quitadas > 0) tx.set(ref, { userId: uid, connections: nuevas });
    return quitadas;
  });
}

module.exports = {
  CONEXIONES,
  SECRETOS,
  VALIDACIONES,
  refConexiones,
  refSecreto,
  refValidacion,
  conexionesDe,
  leerConexiones,
  cuentasDePortafolioActivas,
  purgarValidacionesVencidas,
  quitarAsignacionesDeCuenta,
};
