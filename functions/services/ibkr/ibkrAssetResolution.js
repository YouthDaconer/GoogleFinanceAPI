/**
 * HU 8.4.1 — En qué activo de Portastock queda una operación de IBKR.
 *
 * Orden de resolución (RN-8.4-A), solo para acciones y ETF:
 *
 * | Paso | Fuente                                   | Se aplica si…                                        | Origen      |
 * |------|------------------------------------------|------------------------------------------------------|-------------|
 * | 1    | Mi memoria por instrumento (`Conid`)     | Siempre                                              | memoria     |
 * | 2    | Mi memoria por símbolo (la del archivo)  | El símbolo no tiene en mi memoria otro `Conid`, y si | memoria     |
 * |      |                                          | la bolsa está en la tabla, el sufijo le corresponde  |             |
 * | 3    | Catálogo global                          | Nunca resolví ese símbolo (DT-7) y el ticker cuadra  | automatico  |
 * |      |                                          | con una bolsa de la tabla (RN-8.4-J)                 |             |
 * | 4    | El mismo símbolo                         | La bolsa es de EE. UU.                               | automatico  |
 *
 * - El primer paso que aplica da el **candidato**; si su ticker ya no existe en
 *   las fuentes de datos, la operación queda sin activo, sin probar el siguiente
 *   (RN-8.4-B, DT-5). Un paso que no aplica deja pasar al siguiente.
 * - La tabla de bolsas la reutiliza la propuesta por bolsa de la HU 8.4.3.
 *
 * Funciones puras: el acceso a la memoria y a las cotizaciones lo hace
 * `ibkrAssetResolver`.
 *
 * @module services/ibkr/ibkrAssetResolution
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/refinamiento.md (T3)
 */

/**
 * RN-8.4-J — Bolsa de IBKR (`ListingExchange`) → sufijo del ticker en
 * Portastock. Cadena vacía: sin sufijo (EE. UU.).
 */
const BOLSAS = Object.freeze({
  NASDAQ: '',
  NYSE: '',
  ARCA: '',
  AMEX: '',
  BATS: '',
  LSE: '.L',
  LSEETF: '.L',
  IBIS: '.DE',
  IBIS2: '.DE',
  AEB: '.AS',
  SBF: '.PA',
  BVME: '.MI',
  EBS: '.SW',
  SWX: '.SW',
  TSE: '.TO',
});

/** Bolsas de EE. UU.: el paso 4 prueba el mismo símbolo. */
const BOLSAS_EEUU = Object.freeze(new Set(['NASDAQ', 'NYSE', 'ARCA', 'AMEX', 'BATS']));

/** De dónde salió el activo, para el texto de la vista (RN-8.4-H). */
const ORIGENES = Object.freeze({ memoria: 'memoria', automatico: 'automatico' });

/** Qué paso lo resolvió (traza y logs; la vista solo muestra el origen). */
const VIAS = Object.freeze({
  instrumento: 'instrumento',
  simbolo: 'simbolo',
  catalogo: 'catalogo',
  mismoSimbolo: 'mismoSimbolo',
});

/**
 * @param {unknown} valor
 * @returns {string} En mayúsculas y sin espacios alrededor.
 */
function mayusculas(valor) {
  return typeof valor === 'string' ? valor.trim().toUpperCase() : '';
}

/**
 * El sufijo de Portastock de una bolsa de IBKR, o `null` si no está en la tabla.
 *
 * @param {string|null|undefined} bolsa
 * @returns {string|null}
 */
function sufijoDeBolsa(bolsa) {
  const clave = mayusculas(bolsa);
  return Object.prototype.hasOwnProperty.call(BOLSAS, clave) ? BOLSAS[clave] : null;
}

/**
 * El sufijo de un ticker de Portastock (`VUAA.L` → `.L`), o cadena vacía si no
 * tiene (`MSFT`, `BRK-B`).
 *
 * @param {string|null|undefined} ticker
 * @returns {string}
 */
function sufijoDeTicker(ticker) {
  const coincidencia = /\.[A-Z0-9]+$/.exec(mayusculas(ticker));
  return coincidencia ? coincidencia[0] : '';
}

/**
 * ¿El ticker corresponde a esa bolsa según la tabla? Una bolsa fuera de la
 * tabla nunca cuadra (catálogo, paso 3).
 *
 * @param {string} ticker
 * @param {string|null|undefined} bolsa
 * @returns {boolean}
 */
function cuadraConBolsa(ticker, bolsa) {
  const sufijo = sufijoDeBolsa(bolsa);
  return sufijo !== null && sufijoDeTicker(ticker) === sufijo;
}

/**
 * ¿La bolsa contradice el ticker? Solo si está en la tabla y el sufijo no le
 * corresponde: una bolsa fuera de la tabla no contradice nada (memoria por
 * símbolo, paso 2).
 *
 * @param {string} ticker
 * @param {string|null|undefined} bolsa
 * @returns {boolean}
 */
function contradiceBolsa(ticker, bolsa) {
  return sufijoDeBolsa(bolsa) !== null && !cuadraConBolsa(ticker, bolsa);
}

/**
 * La memoria que necesita la resolución de un tramo, ya leída.
 *
 * @typedef {Object} MemoriaDeResolucion
 * @property {Map<string, {resolvedSymbol: string}>} porInstrumento - `Conid` → equivalencia propia por instrumento.
 * @property {Map<string, {resolvedSymbol: string}>} porSimbolo - Símbolo → equivalencia propia por símbolo.
 * @property {Map<string, Set<string>>} instrumentosDelSimbolo - Símbolo → los `Conid` que tiene en mi memoria.
 * @property {Map<string, {resolvedSymbol: string}>} catalogo - Símbolo → entrada activa del catálogo global.
 */

/**
 * El candidato de una operación compatible: el ticker del primer paso que
 * aplica, o `null` si ninguno aplica.
 *
 * @param {{simbolo: string, conid: string, bolsa: string|null}} operacion - Ya normalizada.
 * @param {MemoriaDeResolucion} memoria
 * @returns {{ticker: string, origin: string, via: string}|null}
 */
function candidatoDeActivo({ simbolo, conid, bolsa }, memoria) {
  const porInstrumento = conid ? memoria.porInstrumento.get(conid) : null;
  if (porInstrumento) {
    return { ticker: porInstrumento.resolvedSymbol, origin: ORIGENES.memoria, via: VIAS.instrumento };
  }
  if (!simbolo) return null;

  const propia = memoria.porSimbolo.get(simbolo) || null;
  const instrumentos = memoria.instrumentosDelSimbolo.get(simbolo) || new Set();
  if (propia) {
    // Escenario 6: el mismo símbolo con otro instrumento ya en mi memoria es otra bolsa.
    const otroInstrumento = [...instrumentos].some((otro) => otro !== conid);
    if (!otroInstrumento && !contradiceBolsa(propia.resolvedSymbol, bolsa)) {
      return { ticker: propia.resolvedSymbol, origin: ORIGENES.memoria, via: VIAS.simbolo };
    }
  }

  // RN-06 y DT-7: el catálogo solo para lo que nunca resolví, ni por símbolo ni por instrumento.
  const nuncaResuelto = !propia && instrumentos.size === 0;
  const global = nuncaResuelto ? memoria.catalogo.get(simbolo) : null;
  if (global && cuadraConBolsa(global.resolvedSymbol, bolsa)) {
    return { ticker: global.resolvedSymbol, origin: ORIGENES.automatico, via: VIAS.catalogo };
  }

  if (BOLSAS_EEUU.has(mayusculas(bolsa))) {
    return { ticker: simbolo, origin: ORIGENES.automatico, via: VIAS.mismoSimbolo };
  }
  return null;
}

/**
 * El activo que se guarda en la operación (`asset`): el candidato, si su ticker
 * existe en las fuentes de datos, con el ticker, tipo y divisa que dan ellas
 * (RN-8.4-B). `null` sin candidato o si el ticker ya no existe (Escenario 8).
 *
 * @param {{ticker: string, origin: string, via: string}|null} candidato
 * @param {Map<string, {ticker: string, assetType: string, currency: string|null}>} existentes
 *   Por ticker en mayúsculas (`ibkrTickerCheck.tickersQueExisten`).
 * @returns {{ticker: string, origin: string, via: string, assetType: string, currency: string|null}|null}
 */
function activoDeOperacion(candidato, existentes) {
  if (!candidato) return null;
  const detalle = existentes.get(mayusculas(candidato.ticker));
  if (!detalle) return null;
  return {
    ticker: detalle.ticker,
    origin: candidato.origin,
    via: candidato.via,
    assetType: detalle.assetType,
    currency: detalle.currency,
  };
}

module.exports = {
  BOLSAS,
  BOLSAS_EEUU,
  ORIGENES,
  VIAS,
  sufijoDeBolsa,
  sufijoDeTicker,
  cuadraConBolsa,
  contradiceBolsa,
  candidatoDeActivo,
  activoDeOperacion,
};
