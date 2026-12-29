/**
 * HU 8.4.1 — Qué tickers existen en el servicio de cotizaciones de la plataforma.
 *
 * La resolución del activo de una operación de IBKR comprueba el ticker al que
 * lleva cada equivalencia (RN-8.4-B). Esta comprobación tiene que distinguir
 * «no existe» de «el servicio no respondió» (DT-4): el cliente general
 * (`financeQuery.getMarketQuotes`) devuelve `[]` cuando falla, y eso mandaría
 * todas las operaciones a la bandeja como «sin equivalencia». Aquí, un fallo
 * lanza `CotizacionesNoDisponibles` y el tramo termina sin guardar nada.
 *
 * `/market-quotes` responde 200 con solo los símbolos que existen y corta la
 * lista a 50 símbolos por petición: se pide en lotes de 50.
 *
 * @module services/ibkr/ibkrTickerCheck
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/refinamiento.md (T1)
 */

const { FINANCE_QUERY_API_URL, getServiceHeaders } = require('../config');
const { detectAssetType } = require('../transactions/services/tickerValidator');

/** Símbolos por petición: el tope de `/market-quotes` (SEC-COST-002 de finance-query). */
const TICKERS_POR_PETICION = 50;

/** Tiempo máximo de cada petición. */
const TIEMPO_MAXIMO_MS = 15000;

/**
 * El servicio de cotizaciones no respondió: no se sabe qué tickers existen.
 */
class CotizacionesNoDisponibles extends Error {
  /**
   * @param {string} detalle - Para el log; nunca lleva datos del usuario.
   */
  constructor(detalle) {
    super(detalle);
    this.name = 'CotizacionesNoDisponibles';
  }
}

/**
 * Un lote de `/market-quotes`.
 *
 * @param {string[]} tickers - Hasta 50, en mayúsculas.
 * @returns {Promise<object[]>}
 * @throws {CotizacionesNoDisponibles}
 */
async function pedirLote(tickers) {
  const url = `${FINANCE_QUERY_API_URL}/market-quotes?symbols=${encodeURIComponent(tickers.join(','))}`;
  const controlador = new AbortController();
  const temporizador = setTimeout(() => controlador.abort(), TIEMPO_MAXIMO_MS);
  try {
    const respuesta = await fetch(url, {
      headers: getServiceHeaders({ Accept: 'application/json' }),
      signal: controlador.signal,
    });
    if (!respuesta.ok) throw new CotizacionesNoDisponibles(`HTTP ${respuesta.status}`);
    const cuerpo = await respuesta.json();
    if (!Array.isArray(cuerpo)) throw new CotizacionesNoDisponibles('respuesta sin lista');
    return cuerpo;
  } catch (error) {
    if (error instanceof CotizacionesNoDisponibles) throw error;
    throw new CotizacionesNoDisponibles(`${error && error.name}: ${error && error.message}`);
  } finally {
    clearTimeout(temporizador);
  }
}

/**
 * Los tickers que existen, con su tipo y su divisa.
 *
 * @param {string[]} tickers
 * @returns {Promise<Map<string, {ticker: string, assetType: string, currency: string|null}>>}
 *   `assetType`: `etf`, `crypto` o `stock` (`tickerValidator.detectAssetType`).
 *   Por ticker en mayúsculas; los que no existen no salen.
 * @throws {CotizacionesNoDisponibles}
 */
async function tickersQueExisten(tickers) {
  const unicos = [...new Set((tickers || []).map((t) => String(t || '').trim().toUpperCase()).filter(Boolean))];
  const existentes = new Map();
  for (let inicio = 0; inicio < unicos.length; inicio += TICKERS_POR_PETICION) {
    const cotizaciones = await pedirLote(unicos.slice(inicio, inicio + TICKERS_POR_PETICION));
    for (const cotizacion of cotizaciones) {
      const ticker = String((cotizacion && cotizacion.symbol) || '').toUpperCase();
      if (!ticker) continue;
      existentes.set(ticker, {
        ticker,
        // El mismo criterio de tipo que la importación por archivo.
        assetType: detectAssetType(cotizacion),
        currency: cotizacion.currency || null,
      });
    }
  }
  return existentes;
}

module.exports = {
  CotizacionesNoDisponibles,
  TICKERS_POR_PETICION,
  tickersQueExisten,
};
