/**
 * HU 8.1 — Qué trae una consulta Flex: cuentas, sección Trades y sus campos.
 *
 * Lectura pura del informe XML de IBKR, sin red ni Firestore. La validación de
 * la conexión la usa para decidir si la consulta sirve (RN-8.1-B, RN-8.1-C); la
 * lectura (HU 8.2.1) saca de él las operaciones en el formato único (RN-8.2-E).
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
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/refinamiento.md (T2)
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

/**
 * DT-3 (HU 8.2.1): formatos de fecha aceptados. `yyyyMMdd` es el de IBKR por
 * defecto; `yyyy-MM-dd` no es ambiguo. `MM/dd/yyyy` y `dd/MM/yyyy` no se
 * distinguen entre sí, así que no se adivinan: un error silencioso movería
 * operaciones de fecha.
 */
const FECHA_COMPACTA = /^(\d{4})(\d{2})(\d{2})$/;
const FECHA_ISO = /^(\d{4})-(\d{2})-(\d{2})$/;
const HORA_COMPACTA = /^(\d{2})(\d{2})(\d{2})$/;
const HORA_CON_PUNTOS = /^(\d{2}):(\d{2})(?::(\d{2}))?$/;

/**
 * @param {number} anio
 * @param {number} mes
 * @param {number} dia
 * @returns {boolean}
 */
function esFechaReal(anio, mes, dia) {
  const fecha = new Date(Date.UTC(anio, mes - 1, dia));
  return fecha.getUTCFullYear() === anio && fecha.getUTCMonth() === mes - 1 && fecha.getUTCDate() === dia;
}

/**
 * Una fecha de IBKR como `YYYY-MM-DD`, tal como llega: sin zona horaria, para
 * que nunca se corra de día (RN-8.2-E).
 *
 * @param {string} texto
 * @returns {string|null} `null` si no es una fecha en un formato aceptado.
 */
function fechaDeIbkr(texto) {
  const limpio = String(texto || '').trim();
  const partes = limpio.match(FECHA_COMPACTA) || limpio.match(FECHA_ISO);
  if (!partes) return null;
  const [, anio, mes, dia] = partes;
  if (!esFechaReal(Number(anio), Number(mes), Number(dia))) return null;
  return `${anio}-${mes}-${dia}`;
}

/**
 * Una hora de IBKR como `HH:mm:ss`.
 *
 * @param {string} texto
 * @returns {string|null}
 */
function horaDeIbkr(texto) {
  const limpio = String(texto || '').trim();
  const partes = limpio.match(HORA_COMPACTA) || limpio.match(HORA_CON_PUNTOS);
  if (!partes) return null;
  const [, horas, minutos, segundos = '00'] = partes;
  if (Number(horas) > 23 || Number(minutos) > 59 || Number(segundos) > 59) return null;
  return `${horas}:${minutos}:${segundos}`;
}

/**
 * Separa el `dateTime` de IBKR (`20261124;103105`, `2026-11-24, 10:31:05`…)
 * en fecha y hora.
 *
 * @param {string} texto
 * @returns {{fecha: string|null, hora: string|null}}
 */
function separarFechaHora(texto) {
  const [fecha = '', hora = ''] = String(texto || '').trim().split(/[;,\sT]+/);
  return { fecha: fechaDeIbkr(fecha), hora: horaDeIbkr(hora) };
}

/**
 * @param {string|undefined} valor
 * @returns {string|null} El texto sin espacios, o `null` si viene vacío.
 */
function texto(valor) {
  const limpio = String(valor ?? '').trim();
  return limpio === '' ? null : limpio;
}

/**
 * Un número de IBKR con toda su precisión (estándar §4.13: no se redondea).
 *
 * @param {string|undefined} valor
 * @returns {number|null}
 */
function numero(valor) {
  const limpio = texto(valor);
  if (limpio === null) return null;
  const leido = Number(limpio.replace(/,/g, ''));
  return Number.isFinite(leido) ? leido : null;
}

/**
 * Compra o venta según `Buy/Sell`; si viene vacío, según el signo de la cantidad.
 *
 * @param {string|null} buySell
 * @param {number|null} cantidad
 * @returns {'compra'|'venta'|null}
 */
function sentido(buySell, cantidad) {
  if (buySell && /^BUY/i.test(buySell)) return 'compra';
  if (buySell && /^SELL/i.test(buySell)) return 'venta';
  if (cantidad > 0) return 'compra';
  if (cantidad < 0) return 'venta';
  return null;
}

/**
 * Una ejecución de IBKR en el formato único (RN-8.2-E).
 *
 * - Cantidad y comisión siempre positivas: IBKR entrega las ventas y las
 *   comisiones en negativo.
 * - Precio, cantidad y comisión con toda su precisión.
 * - Fecha sin zona horaria; la hora, aparte.
 * - El activo tal como llega: no se traduce al ticker de Portastock.
 *
 * @param {Record<string, string>} a - Atributos de la fila `<Trade>`.
 * @returns {object|null} `null` si la fecha no está en un formato aceptado (DT-3).
 */
function operacionDeFila(a) {
  const deDateTime = separarFechaHora(a.dateTime);
  const tradeDate = a.tradeDate !== undefined ? fechaDeIbkr(a.tradeDate) : deDateTime.fecha;
  if (!tradeDate) return null;
  const tradeTime = (a.tradeTime !== undefined ? horaDeIbkr(a.tradeTime) : null) || deDateTime.hora;

  const cantidad = numero(a.quantity);
  const comision = numero(a.ibCommission);
  const original = texto(a.origTradeID);

  return {
    tradeId: texto(a.tradeID),
    orderId: texto(a.ibOrderID),
    executionId: texto(a.ibExecID),
    accountId: texto(a.accountId),
    symbol: texto(a.symbol),
    conid: texto(a.conid),
    isin: texto(a.isin),
    listingExchange: texto(a.listingExchange),
    assetClass: texto(a.assetCategory),
    tradeDate,
    tradeTime,
    side: sentido(texto(a.buySell), cantidad),
    quantity: cantidad === null ? null : Math.abs(cantidad),
    price: numero(a.tradePrice),
    currency: texto(a.currency),
    commission: comision === null ? null : Math.abs(comision),
    commissionCurrency: texto(a.ibCommissionCurrency),
    // IBKR escribe 0 cuando la operación no anula ninguna.
    originalTradeId: original && original !== '0' ? original : null,
  };
}

/**
 * El periodo que cubre el informe, de los atributos `fromDate`/`toDate` de
 * cada `FlexStatement`. Con varias cuentas, el tramo que cubren todas.
 *
 * @param {cheerio.CheerioAPI} $
 * @returns {{desde: string, hasta: string}|null} `null` si IBKR no lo indica.
 */
function periodoDelInforme($) {
  let desde = null;
  let hasta = null;
  $('FlexStatement').each((_, estado) => {
    const inicio = fechaDeIbkr($(estado).attr('fromDate'));
    const fin = fechaDeIbkr($(estado).attr('toDate'));
    if (inicio && (!desde || inicio > desde)) desde = inicio;
    if (fin && (!hasta || fin < hasta)) hasta = fin;
  });
  return desde && hasta ? { desde, hasta } : null;
}

/**
 * Lee las operaciones del informe (HU 8.2.1).
 *
 * No decide nada: devuelve lo que la lectura necesita para decidir si guarda
 * (RN-8.2.1-C: o se guarda todo lo que corresponde, o nada).
 *
 * @param {string} xml
 * @returns {{
 *   cuentas: string[],
 *   periodo: {desde: string, hasta: string}|null,
 *   faltantes: Array<{tipo: string, nombre: string}>,
 *   agrupadaPorOrden: boolean,
 *   formatoDeFechaInvalido: boolean,
 *   operaciones: object[],
 *   sinIdentificador: number,
 * }}
 */
function leerOperaciones(xml) {
  const validacion = leerInformeDeValidacion(xml);
  const $ = cheerio.load(String(xml || ''), { xml: true });

  const operaciones = [];
  let formatoDeFechaInvalido = false;
  let sinIdentificador = 0;

  $('FlexStatement > Trades > Trade').each((_, fila) => {
    const atributos = $(fila).attr() || {};
    const nivel = atributos.levelOfDetail;
    if (nivel && nivel.toUpperCase() !== 'EXECUTION') return;

    const operacion = operacionDeFila(atributos);
    if (!operacion) {
      formatoDeFechaInvalido = true;
      return;
    }
    if (!operacion.tradeId) {
      sinIdentificador += 1;
      return;
    }
    operaciones.push(operacion);
  });

  return {
    cuentas: validacion.cuentas,
    periodo: periodoDelInforme($),
    faltantes: validacion.faltantes.filter((faltante) => faltante.tipo !== 'nivelDeDetalle'),
    agrupadaPorOrden: validacion.seccionTrades && !validacion.detallePorEjecucion,
    formatoDeFechaInvalido,
    operaciones,
    sinIdentificador,
  };
}

module.exports = {
  CAMPOS_REQUERIDOS,
  esInformeXml,
  esInformeNoXml,
  leerInformeDeValidacion,
  fechaDeIbkr,
  horaDeIbkr,
  leerOperaciones,
};
