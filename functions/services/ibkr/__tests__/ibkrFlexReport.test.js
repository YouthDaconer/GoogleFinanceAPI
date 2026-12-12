/**
 * HU 8.1 — Qué trae una consulta Flex (RN-8.1-C, DT-2, DT-3).
 *
 * Las consultas son las de `qa.md` (Q-A … Q-H), escritas como el XML que
 * devuelve `GetStatement`.
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/qa.md (QA-07, QA-08)
 */

const {
  leerInformeDeValidacion,
  esInformeXml,
  esInformeNoXml,
  CAMPOS_REQUERIDOS,
} = require('../ibkrFlexReport');

/** Una ejecución con todos los campos de RN-8.1-C, con overrides. */
const ejecucion = (overrides = {}) => {
  const atributos = {
    accountId: 'U1234567',
    currency: 'USD',
    assetCategory: 'STK',
    symbol: 'VOO',
    conid: '136155102',
    isin: 'US9229083632',
    listingExchange: 'ARCA',
    tradeID: '100001',
    ibOrderID: '200001',
    ibExecID: '0000e0d5.6578f1a2.01.01',
    origTradeID: '',
    tradeDate: '20261120',
    tradeTime: '103000',
    buySell: 'BUY',
    quantity: '2',
    tradePrice: '450.10',
    ibCommission: '-1',
    ibCommissionCurrency: 'USD',
    levelOfDetail: 'EXECUTION',
    ...overrides,
  };
  const texto = Object.entries(atributos)
    .filter(([, valor]) => valor !== undefined)
    .map(([nombre, valor]) => `${nombre}="${valor}"`)
    .join(' ');
  return `<Trade ${texto} />`;
};

/** Un FlexStatement de una cuenta, con sus secciones. */
const estado = (cuenta, { trades = [ejecucion({ accountId: cuenta })], openPositions = true, sinTrades = false } = {}) => `
  <FlexStatement accountId="${cuenta}" fromDate="20251127" toDate="20261126">
    ${sinTrades ? '' : `<Trades>${trades.join('')}</Trades>`}
    ${openPositions ? '<OpenPositions><OpenPosition accountId="' + cuenta + '" symbol="VOO" position="5" /></OpenPositions>' : ''}
  </FlexStatement>`;

const informe = (...estados) => `<?xml version="1.0" encoding="UTF-8"?>
<FlexQueryResponse queryName="Portastock" type="AF">
  <FlexStatements count="${estados.length}">${estados.join('')}</FlexStatements>
</FlexQueryResponse>`;

describe('leerInformeDeValidacion — HU 8.1 RN-8.1-C', () => {
  it('Q-A: lista las dos cuentas, sin faltantes y con Open Positions', () => {
    const resultado = leerInformeDeValidacion(informe(estado('U1234567'), estado('U7654321')));

    expect(resultado.cuentas).toEqual(['U1234567', 'U7654321']);
    expect(resultado.faltantes).toEqual([]);
    expect(resultado.seccionTrades).toBe(true);
    expect(resultado.detallePorEjecucion).toBe(true);
    expect(resultado.tieneOpenPositions).toBe(true);
    expect(resultado.sinOperaciones).toBe(false);
  });

  it('Q-C: sin la sección Trades, el faltante es la sección', () => {
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { sinTrades: true })));

    expect(resultado.faltantes).toEqual([{ tipo: 'seccion', nombre: 'Trades' }]);
    expect(resultado.cuentas).toEqual(['U1234567']);
  });

  it('Q-D: sin IB Execution ID ni Original Trade ID, lista esos dos con su nombre de IBKR (QA-07)', () => {
    const trades = [ejecucion({ ibExecID: undefined, origTradeID: undefined })];
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { trades })));

    expect(resultado.faltantes).toEqual([
      { tipo: 'campo', nombre: 'IB Execution ID' },
      { tipo: 'campo', nombre: 'Original Trade ID' },
    ]);
  });

  it('un campo vacío cuenta como presente: IBKR escribe el atributo aunque no haya valor', () => {
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { trades: [ejecucion({ origTradeID: '' })] })));

    expect(resultado.faltantes).toEqual([]);
  });

  it('Trade Time se acepta también como dateTime', () => {
    const trades = [ejecucion({ tradeTime: undefined, dateTime: '20261120;103000' })];
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { trades })));

    expect(resultado.faltantes).toEqual([]);
  });

  it('Q-E: sin Open Positions no falta nada, pero lo indica (QA-08)', () => {
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { openPositions: false })));

    expect(resultado.faltantes).toEqual([]);
    expect(resultado.tieneOpenPositions).toBe(false);
  });

  it('Q-H: agrupada por orden, el faltante es el nivel de detalle por ejecución (QA-07)', () => {
    const trades = ['<Order accountId="U1234567" symbol="VOO" levelOfDetail="ORDER" quantity="2" />'];
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { trades })));

    expect(resultado.detallePorEjecucion).toBe(false);
    expect(resultado.faltantes).toEqual([{ tipo: 'nivelDeDetalle', nombre: 'Execution' }]);
  });

  it('con ejecuciones y órdenes a la vez, el detalle por ejecución está presente', () => {
    const trades = [ejecucion(), '<Order accountId="U1234567" levelOfDetail="ORDER" />'];
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { trades })));

    expect(resultado.detallePorEjecucion).toBe(true);
    expect(resultado.faltantes).toEqual([]);
  });

  it('DT-3: Trades vacía no tiene faltantes, pero los campos quedan sin comprobar', () => {
    const resultado = leerInformeDeValidacion(informe(estado('U1234567', { trades: [] })));

    expect(resultado.faltantes).toEqual([]);
    expect(resultado.sinOperaciones).toBe(true);
  });

  it('una cuenta repetida en dos FlexStatement se lista una vez', () => {
    const resultado = leerInformeDeValidacion(informe(estado('U1234567'), estado('U1234567')));

    expect(resultado.cuentas).toEqual(['U1234567']);
  });

  it('sin ningún FlexStatement con cuenta, falta Account ID', () => {
    const resultado = leerInformeDeValidacion(informe('<FlexStatement><Trades></Trades></FlexStatement>'));

    expect(resultado.faltantes).toContainEqual({ tipo: 'cuentas', nombre: 'Account ID' });
  });

  it('exige los 18 campos de RN-8.1-C', () => {
    expect(CAMPOS_REQUERIDOS.map((campo) => campo.nombre)).toEqual([
      'Trade ID', 'IB Order ID', 'IB Execution ID', 'Original Trade ID',
      'Conid', 'ISIN', 'Symbol', 'ListingExchange', 'Asset Class',
      'Trade Date', 'Trade Time', 'Buy/Sell', 'Quantity', 'Trade Price',
      'IB Commission', 'IB Commission Currency', 'Currency', 'Account ID',
    ]);
  });
});

describe('formato del informe — HU 8.1 DT-2', () => {
  it('reconoce el informe XML', () => {
    expect(esInformeXml(informe(estado('U1234567')))).toBe(true);
    expect(esInformeXml('<FlexStatementResponse><Status>Warn</Status></FlexStatementResponse>')).toBe(false);
  });

  it('un CSV o un texto delimitado es un informe en otro formato', () => {
    expect(esInformeNoXml('"ClientAccountID","Symbol","TradeID"\n"U1234567","VOO","100001"')).toBe(true);
    expect(esInformeNoXml('ClientAccountID|Symbol|TradeID\nU1234567|VOO|100001')).toBe(true);
  });

  it('una página HTML o un texto suelto no son un informe', () => {
    expect(esInformeNoXml('<html><body>Service Unavailable</body></html>')).toBe(false);
    expect(esInformeNoXml('Service Unavailable')).toBe(false);
    expect(esInformeNoXml('')).toBe(false);
  });
});
