/**
 * HU 8.1 — Qué trae una consulta Flex: cuentas, sección Trades y sus campos.
 *
 * Lectura pura del informe XML de IBKR, sin red ni Firestore. La validación de
 * la conexión la usa para decidir si la consulta sirve (RN-8.1-B, RN-8.1-C); la
 * HU 8.2.1 la ampliará para leer las operaciones.
 *
 * Forma del informe (Activity Flex, formato XML):
 *
 *   <FlexQueryResponse>
 *     <FlexStatements>
 *       <FlexStatement accountId="U1234567" …>
 *         <Trades>
 *           <Trade levelOfDetail="EXECUTION" tradeID="…" ibExecID="…" … />   ← por ejecución
 *           <Order levelOfDetail="ORDER" … />                                 ← por orden
 *         </Trades>
 *         <OpenPositions>…</OpenPositions>
 *
 * IBKR escribe como atributo cada campo elegido en la consulta, aunque venga
 * vacío; por eso los campos se comprueban sobre la primera ejecución.
 *
 * Los nombres de los atributos salen de la guía de referencia de Trades de
 * IBKR; la prueba real con la cuenta del PO (T30) los confirma. Donde IBKR
 * tiene dos nombres para el mismo dato se aceptan los dos.
 *
 * @module services/ibkr/ibkrFlexReport
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (T3)
 */

const cheerio = require('cheerio');

/**
 * Campos de la sección Trades que exige RN-8.1-C: el nombre con que IBKR los
 * muestra al configurar la consulta, y los atributos XML que los representan.
 */
const CAMPOS_REQUERIDOS = [
  { nombre: 'Trade ID', atributos: ['tradeID'] },
  { nombre: 'IB Order ID', atributos: ['ibOrderID'] },
  { nombre: 'IB Execution ID', atributos: ['ibExecID'] },
  { nombre: 'Original Trade ID', atributos: ['origTradeID'] },
  { nombre: 'Conid', atributos: ['conid'] },
  { nombre: 'ISIN', atributos: ['isin'] },
  { nombre: 'Symbol', atributos: ['symbol'] },
  { nombre: 'ListingExchange', atributos: ['listingExchange'] },
  { nombre: 'Asset Class', atributos: ['assetCategory'] },
  { nombre: 'Trade Date', atributos: ['tradeDate'] },
  { nombre: 'Trade Time', atributos: ['tradeTime', 'dateTime'] },
  { nombre: 'Buy/Sell', atributos: ['buySell'] },
  { nombre: 'Quantity', atributos: ['quantity'] },
  { nombre: 'Trade Price', atributos: ['tradePrice'] },
  { nombre: 'IB Commission', atributos: ['ibCommission'] },
  { nombre: 'IB Commission Currency', atributos: ['ibCommissionCurrency'] },
  { nombre: 'Currency', atributos: ['currency'] },
  { nombre: 'Account ID', atributos: ['accountId'] },
];

/** Filas de Trades que no son una ejecución: agrupadas por orden o resumidas. */
const FILAS_AGRUPADAS = ['Order', 'SymbolSummary', 'AssetSummary'];

/**
 * ¿El texto es un informe Flex en XML?
 *
 * @param {string} texto
 * @returns {boolean}
 */
function esInformeXml(texto) {
  return /<FlexQueryResponse[\s>]/.test(String(texto || ''));
}

/**
 * ¿El texto parece un informe en CSV o en texto delimitado (no XML)? Es una
 * consulta configurada con otro formato (DT-2): no es un error de IBKR.
 *
 * @param {string} texto
 * @returns {boolean}
 */
function esInformeNoXml(texto) {
  const contenido = String(texto || '').trim();
  if (!contenido || contenido.startsWith('<')) return false;
  const primeraLinea = contenido.split(/\r?\n/)[0];
  return primeraLinea.split(/[,|\t]/).length >= 3;
}

/**
 * Lee lo que la validación necesita del informe XML.
 *
 * @param {string} xml - Respuesta de `GetStatement` con el informe.
 * @returns {{
 *   cuentas: string[],
 *   seccionTrades: boolean,
 *   detallePorEjecucion: boolean,
 *   sinOperaciones: boolean,
 *   tieneOpenPositions: boolean,
 *   faltantes: Array<{tipo: 'seccion'|'campo'|'nivelDeDetalle'|'cuentas', nombre: string}>,
 * }}
 */
function leerInformeDeValidacion(xml) {
  const $ = cheerio.load(String(xml || ''), { xml: true });
  const estados = $('FlexStatement');

  const cuentas = [];
  estados.each((_, estado) => {
    const cuenta = ($(estado).attr('accountId') || '').trim();
    if (cuenta && !cuentas.includes(cuenta)) cuentas.push(cuenta);
  });

  const seccionTrades = $('FlexStatement > Trades').length > 0;
  const tieneOpenPositions = $('FlexStatement > OpenPositions').length > 0;

  const ejecuciones = $('FlexStatement > Trades > Trade').filter((_, fila) => {
    const nivel = $(fila).attr('levelOfDetail');
    return !nivel || nivel.toUpperCase() === 'EXECUTION';
  });
  const agrupadas = $('FlexStatement > Trades').children(FILAS_AGRUPADAS.join(','));

  const faltantes = [];

  if (cuentas.length === 0) {
    faltantes.push({ tipo: 'cuentas', nombre: 'Account ID' });
  }

  if (!seccionTrades) {
    faltantes.push({ tipo: 'seccion', nombre: 'Trades' });
    return {
      cuentas, seccionTrades, detallePorEjecucion: false, sinOperaciones: false, tieneOpenPositions, faltantes,
    };
  }

  const detallePorEjecucion = ejecuciones.length > 0 || agrupadas.length === 0;
  if (!detallePorEjecucion) {
    faltantes.push({ tipo: 'nivelDeDetalle', nombre: 'Execution' });
  }

  // DT-3: sin operaciones en el periodo, IBKR no escribe ningún atributo y los
  // campos no se pueden comprobar. No es un faltante: es un aviso.
  const sinOperaciones = ejecuciones.length === 0 && agrupadas.length === 0;

  if (ejecuciones.length > 0) {
    const atributos = ejecuciones.first().attr() || {};
    CAMPOS_REQUERIDOS
      .filter((campo) => !campo.atributos.some((atributo) => atributo in atributos))
      .forEach((campo) => faltantes.push({ tipo: 'campo', nombre: campo.nombre }));
  }

  return {
    cuentas, seccionTrades, detallePorEjecucion, sinOperaciones, tieneOpenPositions, faltantes,
  };
}

module.exports = {
  CAMPOS_REQUERIDOS,
  esInformeXml,
  esInformeNoXml,
  leerInformeDeValidacion,
};
