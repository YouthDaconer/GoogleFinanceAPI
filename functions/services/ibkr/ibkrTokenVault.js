/**
 * HU 8.1 — El *token* de IBKR se guarda cifrado con Cloud KMS (RN-8.1-F).
 *
 * KMS y no Secret Manager: Secret Manager cobra por cada versión activa y con
 * un *token* por conexión saldría a unos US$60/mes con 1.000 usuarios
 * (FEAT-IBKR-001 F-7). Con KMS se paga la llave y las operaciones.
 *
 * En esta historia el *token* sólo se cifra: el guardado no se vuelve a usar
 * hasta la HU 8.2.1, que añadirá descifrar.
 *
 * @module services/ibkr/ibkrTokenVault
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T5)
 */

const { nombreDeLlaveKms } = require('./ibkrConfig');

let cliente = null;

/**
 * El cliente se crea al primer uso: cargarlo en frío añade arranque a todas
 * las funciones del archivo, y sólo lo necesita la validación.
 *
 * @returns {import('@google-cloud/kms').KeyManagementServiceClient}
 */
function obtenerCliente() {
  if (!cliente) {
    const { KeyManagementServiceClient } = require('@google-cloud/kms');
    cliente = new KeyManagementServiceClient();
  }
  return cliente;
}

/**
 * @param {string} token
 * @returns {Promise<{tokenCiphertext: string, kmsKey: string}>} El cifrado en
 *   base64 y la versión de la llave que lo cifró.
 */
async function cifrarToken(token) {
  const [respuesta] = await obtenerCliente().encrypt({
    name: nombreDeLlaveKms(),
    plaintext: Buffer.from(String(token), 'utf8'),
  });
  return {
    tokenCiphertext: Buffer.from(respuesta.ciphertext).toString('base64'),
    kmsKey: respuesta.name || nombreDeLlaveKms(),
  };
}

module.exports = { cifrarToken };
