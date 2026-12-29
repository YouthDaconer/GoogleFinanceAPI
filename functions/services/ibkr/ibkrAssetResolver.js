/**
 * HU 8.4.1 — Resuelve el activo de Portastock de las operaciones de un tramo.
 *
 * Reúne lo que necesita el orden de resolución (`ibkrAssetResolution`) con una
 * lectura por lote de cada fuente y **una** consulta de cotizaciones por tramo:
 *
 * 1. mi memoria por instrumento (`Conid`) y por símbolo, la misma de la
 *    importación por archivo de IBKR (`broker:interactive_brokers`, F-4), y los
 *    instrumentos que ya tiene cada símbolo (Escenario 6);
 * 2. el catálogo global activo, solo para los símbolos que nunca resolví
 *    (RN-06, DT-7);
 * 3. el servicio de cotizaciones, para comprobar el ticker de cada candidato
 *    (RN-8.4-B). Si no responde, lanza `CotizacionesNoDisponibles` (DT-4).
 *
 * Devuelve cada operación con `asset` (o `null`) y lo que hay que **aprender**:
 * cada `Conid` que resolvió mi memoria por símbolo se guarda por instrumento
 * (RN-8.4-D, Escenario 1). Aprender no suma evidencia al catálogo global: es
 * una resolución automática, no una decisión del usuario (DT-6).
 *
 * No toca transacciones, activos ni saldos (RN-8.4-I).
 *
 * @module services/ibkr/ibkrAssetResolver
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/refinamiento.md (T3)
 */

const memoria = require('../transactions/services/importMemoryRepository');
const { getActiveEntries } = require('../transactions/services/globalEquivalenceRepository');
const { buildSourceFormatId } = require('../transactions/services/formatFingerprint');
const { normalizeTicker } = require('../transactions/services/tickerValidator');
const { esCompatible } = require('./ibkrTradeClassification');
const { candidatoDeActivo, activoDeOperacion, VIAS } = require('./ibkrAssetResolution');
const { tickersQueExisten } = require('./ibkrTickerCheck');

/** El formato de origen que la importación por archivo asigna a IBKR: la memoria es compartida (F-4). */
const FORMATO_IBKR = buildSourceFormatId({ detectedBroker: 'interactive_brokers' });

/**
 * Los datos de una operación con los que se resuelve, normalizados como en la
 * importación por archivo.
 *
 * @param {object} operacion
 * @returns {{simbolo: string, conid: string, bolsa: string|null}}
 */
function claveDeResolucion(operacion) {
  return {
    simbolo: normalizeTicker(operacion.symbol),
    conid: String(operacion.conid === null || operacion.conid === undefined ? '' : operacion.conid).trim(),
    bolsa: operacion.listingExchange || null,
  };
}

/**
 * @param {string[]} valores
 * @returns {string[]} Sin vacíos ni repetidos.
 */
function unicos(valores) {
  return [...new Set(valores.filter(Boolean))];
}

/**
 * Lee la memoria y el catálogo que necesitan las operaciones.
 *
 * @param {string} userId
 * @param {Array<{simbolo: string, conid: string}>} claves
 * @returns {Promise<import('./ibkrAssetResolution').MemoriaDeResolucion>}
 */
async function leerMemoria(userId, claves) {
  const simbolos = unicos(claves.map((clave) => clave.simbolo));
  const conids = unicos(claves.map((clave) => clave.conid));

  const [porInstrumento, propias, instrumentosDelSimbolo] = await Promise.all([
    memoria.getInstrumentEquivalences(userId, FORMATO_IBKR, conids),
    memoria.getUserEquivalences(userId, FORMATO_IBKR, simbolos),
    memoria.getInstrumentSymbolsInMemory(userId, FORMATO_IBKR, simbolos),
  ]);
  const porSimbolo = new Map(Object.entries(propias));

  const nuncaResueltos = simbolos.filter((simbolo) => !porSimbolo.has(simbolo) && !instrumentosDelSimbolo.has(simbolo));
  const entradas = await getActiveEntries(nuncaResueltos.map((simbolo) => memoria.buildEquivalenceKey(FORMATO_IBKR, simbolo)));
  const catalogo = new Map();
  for (const simbolo of nuncaResueltos) {
    const entrada = entradas[memoria.buildEquivalenceKey(FORMATO_IBKR, simbolo)];
    if (entrada) catalogo.set(simbolo, entrada);
  }

  return { porInstrumento, porSimbolo, instrumentosDelSimbolo, catalogo };
}

/**
 * Resuelve el activo de cada operación.
 *
 * @param {string} userId
 * @param {object[]} operaciones - En el formato único (`leerOperaciones`).
 * @param {{verificar?: (tickers: string[]) => Promise<Map<string, object>>}} [opciones]
 *   `verificar`: qué tickers existen (los tests lo simulan).
 * @returns {Promise<{operaciones: object[], aprender: object[]}>}
 *   `operaciones`: las mismas, con `asset` (`null` en las no compatibles y en
 *   las que no se resolvieron). `aprender`: equivalencias por instrumento a
 *   guardar, una por `Conid`.
 * @throws {import('./ibkrTickerCheck').CotizacionesNoDisponibles}
 */
async function resolverActivos(userId, operaciones, { verificar = tickersQueExisten } = {}) {
  const compatibles = operaciones.filter(esCompatible);
  if (compatibles.length === 0) {
    return { operaciones: operaciones.map((operacion) => ({ ...operacion, asset: null })), aprender: [] };
  }

  const claves = new Map(compatibles.map((operacion) => [operacion, claveDeResolucion(operacion)]));
  const memoriaLeida = await leerMemoria(userId, [...claves.values()]);
  const candidatos = new Map(compatibles.map((operacion) => [operacion, candidatoDeActivo(claves.get(operacion), memoriaLeida)]));
  const existentes = await verificar(unicos([...candidatos.values()].filter(Boolean).map((candidato) => candidato.ticker)));

  const aprender = new Map();
  const resueltas = operaciones.map((operacion) => {
    if (!claves.has(operacion)) return { ...operacion, asset: null };
    const asset = activoDeOperacion(candidatos.get(operacion), existentes);
    const { simbolo, conid } = claves.get(operacion);
    if (asset && asset.via === VIAS.simbolo && conid) {
      aprender.set(conid, {
        conid,
        sourceSymbol: simbolo,
        listingExchange: operacion.listingExchange || null,
        resolvedSymbol: asset.ticker,
        assetType: asset.assetType,
        currency: asset.currency,
      });
    }
    return { ...operacion, asset };
  });

  return { operaciones: resueltas, aprender: [...aprender.values()] };
}

/**
 * Guarda lo aprendido por instrumento (Escenario 1). Releer lo resuelve por
 * instrumento y ya no aprende nada (QA-09).
 *
 * @param {string} userId
 * @param {object[]} aprender - El de `resolverActivos`.
 * @returns {Promise<number>} Cuántas equivalencias se guardaron.
 */
async function guardarAprendido(userId, aprender) {
  if (!aprender || aprender.length === 0) return 0;
  return memoria.saveInstrumentEquivalences(userId, FORMATO_IBKR, aprender);
}

/**
 * Cuántas operaciones resolvió cada origen, para el log del tramo.
 *
 * @param {object[]} operaciones - Con `asset`.
 * @returns {{memoria: number, automatico: number, sinActivo: number}}
 */
function resumenDeResolucion(operaciones) {
  return operaciones.filter(esCompatible).reduce((resumen, operacion) => {
    const clave = operacion.asset ? operacion.asset.origin : 'sinActivo';
    return { ...resumen, [clave]: (resumen[clave] || 0) + 1 };
  }, { memoria: 0, automatico: 0, sinActivo: 0 });
}

module.exports = {
  FORMATO_IBKR,
  resolverActivos,
  guardarAprendido,
  resumenDeResolucion,
};
