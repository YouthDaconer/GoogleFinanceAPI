/**
 * HU 8.1 / DT-7 — Por dónde sale cada petición al Flex Web Service de IBKR.
 *
 * IBKR (su CDN) responde `403 Access Denied` a las peticiones que salen de
 * Cloud Run, donde corren las funciones; desde AWS Lambda responde normal.
 * Por eso, en producción, la petición la hace el relevo de la API de AWS
 * (`POST /v2/ibkr/flex` de finance-query) y aquí solo se elige la vía:
 *
 * - `relevo` (por defecto): POST al relevo con el token de servicio. El
 *   *token* de IBKR va en el cuerpo, nunca en la URL.
 * - `directo`: la petición sale de esta función (desarrollo local).
 *
 * Contrato de un transporte:
 *   `(accion, {t, q, v, fd?, td?}) => Promise<{estado: number, texto: string} | {detalle: string}>`
 * Los dos transportes aceptan los mismos parámetros (HU 8.2.3: el periodo
 * `fd`/`td` de `SendRequest`), así que son intercambiables.
 * `detalle` es un diagnóstico seguro para los registros (`red:ECONNRESET`,
 * `relevo:http:401`…): nunca la URL ni el mensaje del error, que pueden traer
 * el *token* (RN-8.1-F). El cliente decide la causa.
 *
 * @module services/ibkr/ibkrFlexTransport
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (DT-7)
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/refinamiento.md (T3)
 */

const config = require('./ibkrConfig');
const { FINANCE_QUERY_API_URL, getServiceHeaders } = require('../config');

/** Forma de un código seguro (nombres de error, códigos de red). */
const CODIGO_SEGURO = /^[A-Za-z_]{1,40}$/;

/**
 * El código de un error de red (`ECONNRESET`, `UND_ERR_CONNECT_TIMEOUT`,
 * `TimeoutError`…), solo si tiene forma de código: el mensaje no se mira.
 *
 * @param {unknown} error
 * @returns {string}
 */
function codigoDeRed(error) {
  const candidatos = [error?.cause?.code, error?.code, error?.name];
  const codigo = candidatos.find((c) => typeof c === 'string' && CODIGO_SEGURO.test(c));
  return codigo || 'desconocido';
}

/**
 * La petición sale de esta función, directa a IBKR.
 *
 * @param {Function} [fetchImpl]
 */
function transporteDirecto(fetchImpl = fetch) {
  return async (accion, parametros) => {
    const url = `${config.FLEX_BASE_URL}/${accion}?${new URLSearchParams(parametros).toString()}`;
    let respuesta;
    try {
      respuesta = await fetchImpl(url, {
        headers: { 'User-Agent': config.USER_AGENT },
        signal: AbortSignal.timeout(config.TIEMPO_POR_PETICION_MS),
      });
    } catch (error) {
      return { detalle: `red:${codigoDeRed(error)}` };
    }
    if (!respuesta.ok) {
      return { detalle: `http:${Number.isInteger(respuesta.status) ? respuesta.status : '?'}` };
    }
    try {
      return { estado: respuesta.status ?? 200, texto: await respuesta.text() };
    } catch (error) {
      return { detalle: `lectura:${codigoDeRed(error)}` };
    }
  };
}

/** Dirección del relevo: la API de AWS sin el `/v1` de las rutas de mercado. */
function urlDelRelevo() {
  return `${FINANCE_QUERY_API_URL.replace(/\/v1\/?$/, '').replace(/\/$/, '')}${config.RUTA_RELEVO}`;
}

/**
 * La petición la hace el relevo de la API de AWS.
 *
 * @param {object} [deps]
 * @param {Function} [deps.fetchImpl]
 * @param {string} [deps.url]
 * @param {() => object} [deps.cabeceras] - Incluye el token de servicio.
 */
function transporteRelevo({ fetchImpl = fetch, url = urlDelRelevo(), cabeceras = getServiceHeaders } = {}) {
  // HU 8.2.3: el periodo (`fd`/`td`) viaja tal cual; el relevo lo valida.
  return async (accion, { t, q, fd, td }) => {
    let respuesta;
    try {
      respuesta = await fetchImpl(url, {
        method: 'POST',
        headers: cabeceras(),
        body: JSON.stringify({ accion, token: t, q, ...(fd ? { fd, td } : {}) }),
        signal: AbortSignal.timeout(config.TIEMPO_POR_PETICION_MS + config.MARGEN_DEL_RELEVO_MS),
      });
    } catch (error) {
      return { detalle: `relevo:red:${codigoDeRed(error)}` };
    }
    if (!respuesta.ok) {
      return { detalle: `relevo:http:${Number.isInteger(respuesta.status) ? respuesta.status : '?'}` };
    }

    let datos;
    try {
      datos = await respuesta.json();
    } catch (error) {
      return { detalle: 'relevo:respuestaIrreconocible' };
    }

    // El relevo no pudo hablar con IBKR: su error ya es un código seguro.
    if (typeof datos?.error === 'string') {
      const [tipo, codigo] = datos.error.split(':');
      return tipo === 'red' && CODIGO_SEGURO.test(codigo || '')
        ? { detalle: `relevo:red:${codigo}` }
        : { detalle: 'relevo:respuestaIrreconocible' };
    }

    if (!Number.isInteger(datos?.estado) || typeof datos?.cuerpo !== 'string') {
      return { detalle: 'relevo:respuestaIrreconocible' };
    }
    if (datos.estado < 200 || datos.estado > 299) {
      return { detalle: `http:${datos.estado}` };
    }
    return { estado: datos.estado, texto: datos.cuerpo };
  };
}

/**
 * La vía de producción, salvo que `IBKR_FLEX_TRANSPORT=directo`.
 * Se lee en cada llamada: el entorno puede cambiar entre pruebas.
 */
function transportePorDefecto() {
  return process.env.IBKR_FLEX_TRANSPORT === 'directo' ? transporteDirecto() : transporteRelevo();
}

module.exports = {
  codigoDeRed,
  transporteDirecto,
  transporteRelevo,
  transportePorDefecto,
  urlDelRelevo,
};
