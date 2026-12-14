/**
 * HU 8.1 — Cliente del Flex Web Service de IBKR.
 *
 * Dos pasos (FEAT-IBKR-001 §3):
 *
 *   1. `SendRequest?t={token}&q={queryId}&v=3` → `ReferenceCode`.
 *   2. `GetStatement?t={token}&q={ReferenceCode}&v=3` → el informe, o 1019
 *      mientras IBKR lo genera.
 *
 * Reglas que este cliente garantiza (Escenario 4, RN-8.1-D):
 *
 * - El 1019 se vuelve a pedir con pausa, como mucho 60 s en total.
 * - **Ningún otro error se reintenta**: 1018 y 1025 significan que IBKR ya está
 *   limitando el *token*, e insistir alarga el bloqueo.
 * - Cada petición pasa antes por `reservar()`, el presupuesto por *token*
 *   (1 por segundo, 10 por minuto): si no hay cupo no se llama a IBKR.
 * - Los errores son `IbkrFlexError` con una causa y el código de IBKR; nunca
 *   llevan la URL ni el *token* (RN-8.1-F).
 * - Por dónde sale cada petición lo decide el transporte (DT-7): en
 *   producción, el relevo de la API de AWS (`ibkrFlexTransport`).
 * - HU 8.2.3: con un `periodo`, `SendRequest` lleva `fd`/`td` (`yyyymmdd`,
 *   hasta 365 días, documentado por IBKR). Sin él, IBKR usa el periodo
 *   configurado en la consulta, como en la validación de la HU 8.1.
 *
 * @module services/ibkr/ibkrFlexClient
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T2)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T3, DT-1)
 */

const cheerio = require('cheerio');
const config = require('./ibkrConfig');
const { esInformeXml, esInformeNoXml } = require('./ibkrFlexReport');
const { transporteDirecto, transportePorDefecto } = require('./ibkrFlexTransport');

/** Error de IBKR ya traducido a una causa (RN-8.1-D). Sin URL ni *token*. */
class IbkrFlexError extends Error {
  /**
   * @param {string} causa - Clave de `ibkrConfig.CODIGOS_POR_CAUSA`.
   * @param {number|null} [codigoIbkr]
   * @param {string|null} [detalle] - Diagnóstico seguro para los registros
   *   (`http:403`, `red:ECONNRESET`, `envioIrreconocible`…). Nunca la URL ni
   *   el mensaje del error de red: los dos pueden llevar el *token*.
   */
  constructor(causa, codigoIbkr = null, detalle = null) {
    super(`IBKR Flex: ${causa}${codigoIbkr ? ` (${codigoIbkr})` : ''}`);
    this.name = 'IbkrFlexError';
    this.causa = causa;
    this.codigoIbkr = codigoIbkr;
    this.detalle = detalle;
  }
}

/**
 * Lee una respuesta de estado de IBKR (`FlexStatementResponse`).
 *
 * @param {string} texto
 * @returns {{estado: string, referencia: string|null, codigo: number|null}|null}
 *   `null` si el texto no es una respuesta de estado.
 */
function leerRespuestaDeEstado(texto) {
  if (!/<FlexStatementResponse[\s>]/.test(String(texto || ''))) return null;
  const $ = cheerio.load(String(texto), { xml: true });
  const codigo = Number.parseInt($('FlexStatementResponse > ErrorCode').first().text().trim(), 10);
  return {
    estado: $('FlexStatementResponse > Status').first().text().trim(),
    referencia: $('FlexStatementResponse > ReferenceCode').first().text().trim() || null,
    codigo: Number.isFinite(codigo) ? codigo : null,
  };
}

/**
 * `YYYY-MM-DD` → `yyyymmdd`, el formato de fechas de la API Flex.
 *
 * @param {string} fecha
 * @returns {string}
 */
function fechaFlex(fecha) {
  return String(fecha).replace(/-/g, '');
}

/**
 * Los parámetros del periodo de `SendRequest`, o ninguno.
 *
 * @param {{desde: string, hasta: string}|null|undefined} periodo
 * @returns {{fd?: string, td?: string}}
 */
function parametrosDelPeriodo(periodo) {
  return periodo ? { fd: fechaFlex(periodo.desde), td: fechaFlex(periodo.hasta) } : {};
}

/**
 * Una petición a IBKR, con presupuesto, por el transporte elegido.
 *
 * @param {string} accion - `SendRequest` o `GetStatement`.
 * @param {string} token
 * @param {string} q - Número de consulta o código de referencia.
 * @param {{transporte: Function, reservar: () => Promise<boolean>}} deps
 * @param {{fd?: string, td?: string}} [extra] - Periodo, solo en `SendRequest`.
 * @returns {Promise<string>} El cuerpo de la respuesta.
 */
async function pedir(accion, token, q, { transporte, reservar }, extra = {}) {
  if (!(await reservar())) {
    throw new IbkrFlexError('demasiadasPeticiones');
  }
  const resultado = await transporte(accion, { t: token, q, ...extra, v: config.FLEX_VERSION });
  if (resultado.detalle) {
    throw new IbkrFlexError('ibkrNoDisponible', null, resultado.detalle);
  }
  return resultado.texto;
}

/**
 * Pide a IBKR el informe de una consulta Flex.
 *
 * @param {object} params
 * @param {string} params.token
 * @param {string} params.queryId
 * @param {() => Promise<boolean>} params.reservar - Presupuesto por *token*.
 * @param {{desde: string, hasta: string}|null} [params.periodo] - HU 8.2.3:
 *   periodo del informe (`YYYY-MM-DD`, hasta 365 días).
 * @param {Function} [params.transporte] - Ver `ibkrFlexTransport`.
 * @param {Function} [params.fetchImpl] - Atajo de pruebas: transporte directo
 *   con este `fetch`.
 * @param {(ms: number) => Promise<void>} [params.esperar]
 * @param {() => number} [params.ahora]
 * @returns {Promise<{formato: 'xml', contenido: string}|{formato: 'noXml'}>}
 * @throws {IbkrFlexError}
 */
async function obtenerInforme({
  token,
  queryId,
  reservar,
  periodo = null,
  transporte,
  fetchImpl,
  esperar = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  ahora = () => Date.now(),
}) {
  const deps = {
    transporte: transporte || (fetchImpl ? transporteDirecto(fetchImpl) : transportePorDefecto()),
    reservar,
  };
  const inicio = ahora();

  const envio = leerRespuestaDeEstado(await pedir('SendRequest', token, queryId, deps, parametrosDelPeriodo(periodo)));
  if (!envio) {
    throw new IbkrFlexError('ibkrNoDisponible', null, 'envioIrreconocible');
  }
  if (envio.estado !== 'Success' || !envio.referencia) {
    throw new IbkrFlexError(config.causaDeCodigo(envio.codigo), envio.codigo);
  }

  let pausa = config.PRIMERA_PAUSA_MS;
  for (;;) {
    if (ahora() - inicio + pausa > config.ESPERA_MAXIMA_INFORME_MS) {
      throw new IbkrFlexError('informeEnGeneracion', 1019);
    }
    await esperar(pausa);
    pausa = config.PAUSA_ENTRE_CONSULTAS_MS;

    const cuerpo = await pedir('GetStatement', token, envio.referencia, deps);

    if (esInformeXml(cuerpo)) {
      return { formato: 'xml', contenido: cuerpo };
    }

    const estado = leerRespuestaDeEstado(cuerpo);
    if (estado) {
      if (estado.codigo === 1019) continue;
      throw new IbkrFlexError(config.causaDeCodigo(estado.codigo), estado.codigo);
    }

    // DT-2: un informe en CSV o texto es una consulta mal configurada, no un
    // fallo de IBKR. Cualquier otra cosa (una página de error) sí lo es.
    if (esInformeNoXml(cuerpo)) {
      return { formato: 'noXml' };
    }
    throw new IbkrFlexError('ibkrNoDisponible', null, 'informeIrreconocible');
  }
}

module.exports = {
  IbkrFlexError,
  leerRespuestaDeEstado,
  obtenerInforme,
};
