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

// ---------------------------------------------------------------------------
// HU 8.2.1 — Lectura de operaciones en el formato único
// @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/qa.md (QA-02, QA-08)
// ---------------------------------------------------------------------------

const { leerOperaciones, fechaDeIbkr, horaDeIbkr } = require('../ibkrFlexReport');

/** Informe R-1 de qa.md, tal como lo entrega IBKR (ventas y comisiones en negativo). */
const filasR1 = [
  { tradeID: '4419382701', accountId: 'U1234567', symbol: 'VOO', listingExchange: 'ARCA', assetCategory: 'STK', buySell: 'BUY', quantity: '3', tradePrice: '512.4371', currency: 'USD', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261124', tradeTime: '103105' },
  { tradeID: '4419382702', accountId: 'U1234567', symbol: 'VOO', listingExchange: 'ARCA', assetCategory: 'STK', buySell: 'BUY', quantity: '2', tradePrice: '512.44', currency: 'USD', ibCommission: '-0.35', ibCommissionCurrency: 'USD', tradeDate: '20261124', tradeTime: '103106' },
  { tradeID: '4419382711', accountId: 'U1234567', symbol: 'MSFT', listingExchange: 'NASDAQ', assetCategory: 'STK', buySell: 'SELL', quantity: '-4', tradePrice: '421.05', currency: 'USD', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261103', tradeTime: '140200' },
  { tradeID: '4419382712', accountId: 'U1234567', symbol: 'MSFT', listingExchange: 'NASDAQ', assetCategory: 'STK', buySell: 'BUY', quantity: '4', tradePrice: '421.05', currency: 'USD', ibCommission: '1.00', ibCommissionCurrency: 'USD', tradeDate: '20261110', tradeTime: '110200', origTradeID: '4419382711' },
  { tradeID: '4419382720', accountId: 'U1234567', symbol: 'AAPL 20DEC26 250 C', listingExchange: 'CBOE', assetCategory: 'OPT', buySell: 'SELL', quantity: '-1', tradePrice: '3.10', currency: 'USD', ibCommission: '-0.65', ibCommissionCurrency: 'USD', tradeDate: '20261112', tradeTime: '144700' },
  { tradeID: '4419382730', accountId: 'U7654321', symbol: 'VUAA', listingExchange: 'LSEETF', assetCategory: 'STK', buySell: 'BUY', quantity: '10', tradePrice: '104.88', currency: 'USD', ibCommission: '-1.70', ibCommissionCurrency: 'GBP', tradeDate: '20261118', tradeTime: '090500' },
  { tradeID: '4419382740', accountId: 'U1234567', symbol: 'NVDA', listingExchange: 'NASDAQ', assetCategory: 'STK', buySell: 'BUY', quantity: '1', tradePrice: '181.2', currency: 'USD', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261120', tradeTime: '195800' },
];

const filaR1 = (fila) => ejecucion({ conid: '1', isin: 'US0', ibOrderID: `o${fila.tradeID}`, ibExecID: `e${fila.tradeID}`, origTradeID: '', ...fila });

const estadoR1 = (cuenta, filas, { desde = '20260829', hasta = '20261126' } = {}) => `
  <FlexStatement accountId="${cuenta}" fromDate="${desde}" toDate="${hasta}">
    <Trades>${filas.map(filaR1).join('')}</Trades>
  </FlexStatement>`;

const informeR1 = (opciones) => informe(
  estadoR1('U1234567', filasR1.filter((f) => f.accountId === 'U1234567'), opciones),
  estadoR1('U7654321', filasR1.filter((f) => f.accountId === 'U7654321'), opciones),
);

const porId = (operaciones) => Object.fromEntries(operaciones.map((o) => [o.tradeId, o]));

describe('leerOperaciones — HU 8.2.1 RN-8.2-E (QA-02)', () => {
  it('lee las 7 operaciones de R-1 con sus cuentas y el periodo del informe', () => {
    const leido = leerOperaciones(informeR1());

    expect(leido.operaciones).toHaveLength(7);
    expect(leido.cuentas).toEqual(['U1234567', 'U7654321']);
    expect(leido.periodo).toEqual({ desde: '2026-08-29', hasta: '2026-11-26' });
    expect(leido.faltantes).toEqual([]);
    expect(leido.agrupadaPorOrden).toBe(false);
    expect(leido.formatoDeFechaInvalido).toBe(false);
  });

  it('T1: identificador, compra, cantidad 3, precio 512.4371 sin redondear y comisión positiva 1', () => {
    const t1 = porId(leerOperaciones(informeR1()).operaciones)['4419382701'];

    expect(t1).toMatchObject({
      tradeId: '4419382701',
      orderId: 'o4419382701',
      executionId: 'e4419382701',
      accountId: 'U1234567',
      side: 'compra',
      quantity: 3,
      price: 512.4371,
      currency: 'USD',
      commission: 1,
      commissionCurrency: 'USD',
      originalTradeId: null,
    });
  });

  it('T3: una venta llega con cantidad positiva aunque IBKR la envíe en -4', () => {
    const t3 = porId(leerOperaciones(informeR1()).operaciones)['4419382711'];

    expect(t3.side).toBe('venta');
    expect(t3.quantity).toBe(4);
  });

  it('T4: guarda la operación que anula (Original Trade ID 4419382711)', () => {
    expect(porId(leerOperaciones(informeR1()).operaciones)['4419382712'].originalTradeId).toBe('4419382711');
  });

  it('T5: una opción se lee tal como llega, sin clasificar (OPT · AAPL 20DEC26 250 C)', () => {
    const t5 = porId(leerOperaciones(informeR1()).operaciones)['4419382720'];

    expect(t5).toMatchObject({ assetClass: 'OPT', symbol: 'AAPL 20DEC26 250 C', listingExchange: 'CBOE' });
  });

  it('T6: la comisión conserva su divisa (1.70 GBP) y el activo no se traduce (VUAA · LSEETF)', () => {
    const t6 = porId(leerOperaciones(informeR1()).operaciones)['4419382730'];

    expect(t6).toMatchObject({ commission: 1.7, commissionCurrency: 'GBP', symbol: 'VUAA', listingExchange: 'LSEETF' });
  });

  it('T7: la fecha 2026-11-20 no se corre al 21 por zona horaria; la hora 19:58:00 va aparte', () => {
    const t7 = porId(leerOperaciones(informeR1()).operaciones)['4419382740'];

    expect(t7.tradeDate).toBe('2026-11-20');
    expect(t7.tradeTime).toBe('19:58:00');
  });

  it('un Original Trade ID en 0 significa que no anula ninguna', () => {
    const xml = informe(estadoR1('U1234567', [{ ...filasR1[0], origTradeID: '0' }]));

    expect(leerOperaciones(xml).operaciones[0].originalTradeId).toBeNull();
  });

  it('sin tradeTime, toma fecha y hora del dateTime de IBKR (20261124;103105)', () => {
    const xml = informe(estadoR1('U1234567', [{ ...filasR1[0], tradeTime: undefined, tradeDate: undefined, dateTime: '20261124;103105' }]));

    expect(leerOperaciones(xml).operaciones[0]).toMatchObject({ tradeDate: '2026-11-24', tradeTime: '10:31:05' });
  });

  it('acepta también fechas yyyy-MM-dd y horas HH:mm:ss (DT-3)', () => {
    const xml = informe(estadoR1('U1234567', [{ ...filasR1[0], tradeDate: '2026-11-24', tradeTime: '10:31:05' }], { desde: '2026-08-29', hasta: '2026-11-26' }));

    expect(leerOperaciones(xml).operaciones[0]).toMatchObject({ tradeDate: '2026-11-24', tradeTime: '10:31:05' });
  });

  it('DT-3: una fecha MM/dd/yyyy no se adivina: marca el formato como inválido', () => {
    const xml = informe(estadoR1('U1234567', [{ ...filasR1[0], tradeDate: '11/24/2026' }]));

    const leido = leerOperaciones(xml);

    expect(leido.formatoDeFechaInvalido).toBe(true);
    expect(leido.operaciones).toHaveLength(0);
  });

  it('QA-08: una consulta agrupada por orden se marca y no entrega operaciones', () => {
    const xml = informe(`<FlexStatement accountId="U1234567" fromDate="20260829" toDate="20261126"><Trades>
      <Order accountId="U1234567" symbol="VOO" quantity="5" tradeDate="20261124" levelOfDetail="ORDER" />
    </Trades></FlexStatement>`);

    const leido = leerOperaciones(xml);

    expect(leido.agrupadaPorOrden).toBe(true);
    expect(leido.operaciones).toHaveLength(0);
  });

  it('con filas por ejecución y por orden a la vez, solo toma las ejecuciones', () => {
    const xml = informe(`<FlexStatement accountId="U1234567" fromDate="20260829" toDate="20261126"><Trades>
      ${filaR1(filasR1[0])}<Order accountId="U1234567" levelOfDetail="ORDER" quantity="5" />
    </Trades></FlexStatement>`);

    const leido = leerOperaciones(xml);

    expect(leido.agrupadaPorOrden).toBe(false);
    expect(leido.operaciones.map((o) => o.tradeId)).toEqual(['4419382701']);
  });

  it('lista los campos que le faltan a la consulta', () => {
    const xml = informe(estadoR1('U1234567', [{ ...filasR1[0], ibExecID: undefined }]));

    expect(leerOperaciones(xml).faltantes).toEqual([{ tipo: 'campo', nombre: 'IB Execution ID' }]);
  });

  it('una ejecución sin Trade ID no se guarda y se cuenta aparte', () => {
    const xml = informe(estadoR1('U1234567', [filasR1[0], { ...filasR1[1], tradeID: '' }]));

    const leido = leerOperaciones(xml);

    expect(leido.operaciones).toHaveLength(1);
    expect(leido.sinIdentificador).toBe(1);
  });

  it('con varias cuentas, el periodo es el tramo que cubren todas', () => {
    const xml = informe(
      estadoR1('U1234567', [filasR1[0]], { desde: '20260829', hasta: '20261126' }),
      estadoR1('U7654321', [filasR1[5]], { desde: '20260901', hasta: '20261125' }),
    );

    expect(leerOperaciones(xml).periodo).toEqual({ desde: '2026-09-01', hasta: '2026-11-25' });
  });

  it('sin fromDate/toDate el periodo queda sin saber', () => {
    const xml = informe(`<FlexStatement accountId="U1234567"><Trades>${filaR1(filasR1[0])}</Trades></FlexStatement>`);

    expect(leerOperaciones(xml).periodo).toBeNull();
  });
});

describe('fechaDeIbkr y horaDeIbkr — DT-3', () => {
  it.each([
    ['20261124', '2026-11-24'],
    ['2026-11-24', '2026-11-24'],
    ['20260230', null],
    ['11/24/2026', null],
    ['', null],
  ])('%s → %s', (entrada, esperado) => {
    expect(fechaDeIbkr(entrada)).toBe(esperado);
  });

  it.each([
    ['103105', '10:31:05'],
    ['10:31:05', '10:31:05'],
    ['10:31', '10:31:00'],
    ['256000', null],
  ])('%s → %s', (entrada, esperado) => {
    expect(horaDeIbkr(entrada)).toBe(esperado);
  });
});
