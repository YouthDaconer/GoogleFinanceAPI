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
 * HU 8.2.3: una lectura de varios tramos puede gastar el cupo del minuto en un
 * solo tramo. `reservarConEspera` espera el cupo en lugar de rendirse (DT-4),
 * con la misma regla de `decidir`: nunca más de 1 por segundo ni 10 por minuto.
 *
 * @module services/ibkr/ibkrRequestBudget
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T4)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T4, DT-4)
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
 * @returns {{permitido: boolean, sellos: number[], espera?: number}} Con
 *   `permitido`, los sellos del último minuto más el de esta petición. Sin él,
 *   `espera`: los ms que faltan para que quepa (HU 8.2.3).
 */
function decidir(sellos, ahora) {
  const recientes = (Array.isArray(sellos) ? sellos : [])
    .filter((sello) => Number.isFinite(sello) && ahora - sello < config.VENTANA_MINUTO_MS);

  const ultimo = recientes.length > 0 ? Math.max(...recientes) : null;
  const porSeparacion = ultimo === null ? 0 : config.SEPARACION_MINIMA_MS - (ahora - ultimo);
  // Con el minuto lleno, cabe otra cuando sale de la ventana el sello que deja
  // exactamente LIMITE − 1 dentro.
  const ordenados = [...recientes].sort((a, b) => a - b);
  const sobran = ordenados.length - config.LIMITE_PETICIONES_POR_MINUTO;
  const porMinuto = sobran >= 0 ? config.VENTANA_MINUTO_MS - (ahora - ordenados[sobran]) : 0;

  const espera = Math.max(porSeparacion, porMinuto);
  if (espera > 0) {
    return { permitido: false, sellos: recientes, espera };
  }
  return { permitido: true, sellos: [...recientes, ahora] };
}

/**
 * Intenta reservar una petición, en una transacción para que dos peticiones
 * simultáneas no gasten el mismo cupo.
 *
 * @param {string} tokenHash
 * @param {number} ahora
 * @returns {Promise<{permitido: boolean, espera?: number}>}
 */
async function intentarReserva(tokenHash, ahora) {
  const db = admin.firestore();
  const ref = db.collection(COLECCION).doc(tokenHash);

  return db.runTransaction(async (tx) => {
    const snapshot = await tx.get(ref);
    const sellos = snapshot.exists ? snapshot.data().sellos : [];
    const decision = decidir(sellos, ahora);
    if (decision.permitido) {
      tx.set(ref, { sellos: decision.sellos, actualizadoEn: new Date(ahora).toISOString() });
    }
    return { permitido: decision.permitido, espera: decision.espera };
  });
}

/**
 * Reserva una petición con este *token*, sin esperar (validación de la HU 8.1).
 *
 * @param {string} tokenHash
 * @param {number} [ahora]
 * @returns {Promise<boolean>} `false` si no hay cupo: no se debe llamar a IBKR.
 */
async function reservarPeticion(tokenHash, ahora = Date.now()) {
  return (await intentarReserva(tokenHash, ahora)).permitido;
}

/**
 * Reserva una petición esperando el cupo, como mucho `esperaMaxima` (HU 8.2.3,
 * DT-4). Duerme lo justo que dice `decidir`, nunca a ciegas.
 *
 * @param {string} tokenHash
 * @param {object} [opciones]
 * @param {number} [opciones.esperaMaxima]
 * @param {(ms: number) => Promise<void>} [opciones.esperar]
 * @param {() => number} [opciones.ahora]
 * @returns {Promise<boolean>} `false` si el cupo no llegó a tiempo.
 */
async function reservarConEspera(tokenHash, {
  esperaMaxima = config.ESPERA_MAXIMA_CUPO_MS,
  esperar = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  ahora = () => Date.now(),
} = {}) {
  const limite = ahora() + esperaMaxima;
  for (;;) {
    const intento = await intentarReserva(tokenHash, ahora());
    if (intento.permitido) return true;
    if (ahora() + intento.espera > limite) return false;
    await esperar(intento.espera);
  }
}

module.exports = { COLECCION, hashDeToken, decidir, reservarPeticion, reservarConEspera };
