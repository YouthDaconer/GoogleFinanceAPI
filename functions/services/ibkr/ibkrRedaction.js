/**
 * HU 8.1 — El *token* de IBKR nunca aparece en un registro (RN-8.1-F).
 *
 * El *token* viaja en la URL de `SendRequest` (`?t=…`), así que cualquier
 * error de red que incluya la URL, o un `console.error(error)` descuidado, lo
 * dejaría en Cloud Logging. Todo texto que vaya a un registro y pueda haber
 * tocado el *token* pasa por aquí.
 *
 * @module services/ibkr/ibkrRedaction
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T1)
 */

const MASCARA = '••••';

/**
 * Los últimos 4 caracteres del *token*: lo único que se guarda en claro y se
 * muestra (Escenario 6).
 *
 * @param {string} token
 * @returns {string}
 */
function ultimos4(token) {
  return String(token || '').slice(-4);
}

/**
 * Quita el *token* de un texto: sus apariciones literales y cualquier
 * parámetro `t=` de una URL de IBKR.
 *
 * @param {unknown} texto
 * @param {string} [token]
 * @returns {string}
 */
function ocultarToken(texto, token) {
  let resultado = String(texto ?? '');
  if (token) {
    resultado = resultado.split(String(token)).join(`${MASCARA}${ultimos4(token)}`);
  }
  return resultado.replace(/([?&]t=)[^&\s"']+/g, `$1${MASCARA}`);
}

module.exports = { ultimos4, ocultarToken, MASCARA };
