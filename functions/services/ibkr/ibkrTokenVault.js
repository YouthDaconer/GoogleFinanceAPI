/**
 * HU 8.1 — El *token* de IBKR se guarda cifrado con Cloud KMS (RN-8.1-F).
 *
 * KMS y no Secret Manager: Secret Manager cobra por cada versión activa y con
 * un *token* por conexión saldría a unos US$60/mes con 1.000 usuarios
 * (FEAT-IBKR-001 F-7). Con KMS se paga la llave y las operaciones.
 *
 * La HU 8.1 lo cifra al guardar la conexión; la HU 8.2.1 lo descifra para
 * leer las operaciones, solo en el servidor y solo durante la lectura
 * (RN-8.2-L): el texto descifrado no se guarda ni se registra.
 *
 * @module services/ibkr/ibkrTokenVault
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T5)
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T3)
 */

const { nombreDeLlaveKms } = require('./ibkrConfig');

let cliente = null;

/**
 * El cliente se crea al primer uso: cargarlo en frío añade arranque a todas
 * las funciones del archivo, y sólo lo necesitan la validación y la lectura.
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

/**
 * @param {string} tokenCiphertext - El cifrado en base64 que guardó `cifrarToken`.
 * @returns {Promise<string>} El *token*.
 */
async function descifrarToken(tokenCiphertext) {
  const [respuesta] = await obtenerCliente().decrypt({
    name: nombreDeLlaveKms(),
    ciphertext: Buffer.from(String(tokenCiphertext), 'base64'),
  });
  return Buffer.from(respuesta.plaintext).toString('utf8');
}

module.exports = { cifrarToken, descifrarToken };
