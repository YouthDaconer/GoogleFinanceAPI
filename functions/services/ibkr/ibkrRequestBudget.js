/**
 * HU 8.1 — Presupuesto de peticiones a IBKR por *token* (QA-10).
 *
 * IBKR limita por *token*: 1 petición por segundo y 10 por minuto. El
 * `rateLimiter` del proyecto limita por usuario y por acción, que no es lo
 * mismo: seis validaciones seguidas son doce peticiones con el mismo *token*.
 * Pasarse del límite no da un error inocuo: IBKR responde 1018 y, con fallos
 * repetidos, 1025, que bloquea el *token* un rato (FEAT-IBKR-001 §3).
 *
 * El documento se identifica por el SHA-256 del *token*, nunca por el *token*,
 * y el cliente no tiene acceso a la colección (`firestore.rules`).
 *
 * @module services/ibkr/ibkrRequestBudget
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T4)
 */

const crypto = require('crypto');
const admin = require('../firebaseAdmin');
const config = require('./ibkrConfig');

const COLECCION = 'ibkrRequestBudgets';

/**
 * @param {string} token
 * @returns {string} SHA-256 en hexadecimal.
 */
function hashDeToken(token) {
  return crypto.createHash('sha256').update(String(token)).digest('hex');
}

/**
 * Decide si cabe una petición más, sin efectos.
 *
 * @param {number[]} sellos - Instantes (ms) de las peticiones anteriores.
 * @param {number} ahora
 * @returns {{permitido: boolean, sellos: number[]}} Con `permitido`, los sellos
 *   del último minuto más el de esta petición.
 */
function decidir(sellos, ahora) {
  const recientes = (Array.isArray(sellos) ? sellos : [])
    .filter((sello) => Number.isFinite(sello) && ahora - sello < config.VENTANA_MINUTO_MS);

  const muyCerca = recientes.some((sello) => ahora - sello < config.SEPARACION_MINIMA_MS);
  if (muyCerca || recientes.length >= config.LIMITE_PETICIONES_POR_MINUTO) {
    return { permitido: false, sellos: recientes };
  }
  return { permitido: true, sellos: [...recientes, ahora] };
}

/**
 * Reserva una petición con este *token*, en una transacción para que dos
 * validaciones simultáneas no gasten el mismo cupo.
 *
 * @param {string} tokenHash
 * @param {number} [ahora]
 * @returns {Promise<boolean>} `false` si no hay cupo: no se debe llamar a IBKR.
 */
async function reservarPeticion(tokenHash, ahora = Date.now()) {
  const db = admin.firestore();
  const ref = db.collection(COLECCION).doc(tokenHash);

  return db.runTransaction(async (tx) => {
    const snapshot = await tx.get(ref);
    const sellos = snapshot.exists ? snapshot.data().sellos : [];
    const decision = decidir(sellos, ahora);
    if (decision.permitido) {
      tx.set(ref, { sellos: decision.sellos, actualizadoEn: new Date(ahora).toISOString() });
    }
    return decision.permitido;
  });
}

module.exports = { COLECCION, hashDeToken, decidir, reservarPeticion };
