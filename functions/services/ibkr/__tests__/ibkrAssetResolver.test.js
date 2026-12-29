/**
 * HU 8.4.1 — Resolver el activo de las operaciones de un tramo con la memoria
 * de la importación, el catálogo global y el servicio de cotizaciones.
 *
 * Firestore en memoria; cotizaciones simuladas. Datos de `qa.md`: U-PRO con la
 * memoria M0 (`VUAA` → `VUAA.L` por símbolo, enseñada al importar un archivo),
 * U-LIFE sin memoria, el catálogo G0 y los activos que existen en Portastock.
 *
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/qa.md
 */

jest.mock('../../firebaseAdmin', () => ({
  firestore: () => require('../../__tests__/support/firestoreEnMemoria').db,
}));

const { store } = require('../../__tests__/support/firestoreEnMemoria');
const { resolverActivos, guardarAprendido, resumenDeResolucion, FORMATO_IBKR } = require('../ibkrAssetResolver');
const { CotizacionesNoDisponibles } = require('../ibkrTickerCheck');
const memoriaRepo = require('../../transactions/services/importMemoryRepository');

const U_PRO = 'u-pro';
const U_LIFE = 'u-life';

/** Activos que existen en Portastock (servicio de cotizaciones). */
const EXISTEN = {
  'VUAA.L': 'USD', 'VUAA.DE': 'EUR', 'IWDA.AS': 'EUR', MSFT: 'USD', 'CSPX.L': 'USD', 'SGLN.L': 'USD', 'SGLD.L': 'USD',
};

/** Cotizaciones simuladas: existe lo de `EXISTEN` menos lo de `faltan`. */
const cotizaciones = (faltan = []) => jest.fn(async (tickers) => new Map(
  tickers
    .map((t) => t.toUpperCase())
    .filter((t) => EXISTEN[t] && !faltan.includes(t))
    .map((t) => [t, { ticker: t, assetType: 'etf', currency: EXISTEN[t] }]),
));

const operacion = (tradeId, symbol, listingExchange, conid, extra = {}) => ({
  tradeId, accountId: 'U7654321', symbol, listingExchange, conid, assetClass: 'STK', currency: 'USD', ...extra,
});
const A1 = operacion('4419383201', 'VUAA', 'LSEETF', '900001001');
const A2 = operacion('4419383202', 'IWDA', 'AEB', '900001002');
const A3 = operacion('4419383203', 'MSFT', 'NASDAQ', '900001003');
const A4 = operacion('4419383204', 'CSPX', 'LSEETF', '900001004');
const A5 = operacion('4419383205', 'VUAA', 'IBIS', '900001005');
const A6 = operacion('4419383206', 'ZZZQ', 'NASDAQ', '900001006');
const A7 = operacion('4419383207', 'SGLN', 'LSE', '900001007');
const A9 = operacion('4419383209', '0700', 'SEHK', '900001009');
const OPCION = operacion('4419383210', 'AAPL 20DEC26 250 C', 'CBOE', '900001010', { assetClass: 'OPT' });

const rutaSimbolo = (uid, simbolo) => `userData/${uid}/tickerEquivalences/${FORMATO_IBKR}::${simbolo}`;
const rutaInstrumento = (uid, conid) => `userData/${uid}/tickerEquivalences/${FORMATO_IBKR}#conid::${conid}`;
const equivalenciasDe = (uid) => [...store.docs.keys()].filter((r) => r.startsWith(`userData/${uid}/tickerEquivalences/`));

function propia(uid, simbolo, ticker) {
  store.docs.set(rutaSimbolo(uid, simbolo), {
    sourceSymbol: simbolo, resolvedSymbol: ticker, assetType: 'etf', currency: 'USD', sourceFormatId: FORMATO_IBKR,
  });
}

function global(simbolo, ticker, status = 'active') {
  store.docs.set(`symbolEquivalences/${FORMATO_IBKR}::${simbolo}`, {
    sourceFormatId: FORMATO_IBKR, sourceSymbol: simbolo, resolvedSymbol: ticker, assetType: 'etf', currency: 'USD', status,
  });
}

function sembrar() {
  store.docs.clear();
  propia(U_PRO, 'VUAA', 'VUAA.L'); // M0
  global('IWDA', 'IWDA.AS'); // G0
  global('VUAA', 'VUAA.L');
  global('SGLN', 'SGLD.L');
  global('0700', '0700.HK');
}

const porId = (operaciones) => Object.fromEntries(operaciones.map((o) => [o.tradeId, o.asset]));

beforeEach(() => {
  sembrar();
  jest.spyOn(console, 'error').mockImplementation(() => {});
});
afterEach(() => jest.restoreAllMocks());

describe('lo que ya enseñé llega resuelto y se guarda por instrumento — Escenario 1 (QA-01, QA-09)', () => {
  it('A1 queda en VUAA.L «memoria» y se aprende 900001001 → VUAA.L', async () => {
    const { operaciones, aprender } = await resolverActivos(U_PRO, [A1], { verificar: cotizaciones() });

    expect(operaciones[0].asset).toEqual({ ticker: 'VUAA.L', origin: 'memoria', via: 'simbolo', assetType: 'etf', currency: 'USD' });
    expect(aprender).toEqual([{
      conid: '900001001', sourceSymbol: 'VUAA', listingExchange: 'LSEETF', resolvedSymbol: 'VUAA.L', assetType: 'etf', currency: 'USD',
    }]);
  });

  it('guardado y releído: se resuelve por instrumento, sin aprender ni duplicar la equivalencia', async () => {
    const primera = await resolverActivos(U_PRO, [A1], { verificar: cotizaciones() });
    await guardarAprendido(U_PRO, primera.aprender);
    await guardarAprendido(U_PRO, primera.aprender);

    const segunda = await resolverActivos(U_PRO, [A1], { verificar: cotizaciones() });

    expect(segunda.operaciones[0].asset).toMatchObject({ ticker: 'VUAA.L', origin: 'memoria', via: 'instrumento' });
    expect(segunda.aprender).toEqual([]);
    expect(equivalenciasDe(U_PRO).sort()).toEqual([rutaSimbolo(U_PRO, 'VUAA'), rutaInstrumento(U_PRO, '900001001')].sort());
    expect(store.docs.get(rutaInstrumento(U_PRO, '900001001'))).toMatchObject({
      kind: 'instrument', conid: '900001001', sourceSymbol: 'VUAA', instrumentKey: `${FORMATO_IBKR}::VUAA`,
      listingExchange: 'LSEETF', resolvedSymbol: 'VUAA.L',
    });
  });
});

describe('orden de resolución — Escenarios 2, 4 y 5 (QA-02)', () => {
  it('a, b, d, e: catálogo, mismo símbolo, sin equivalencia y ticker que no existe; sin crear memoria propia', async () => {
    const { operaciones, aprender } = await resolverActivos(U_PRO, [A2, A3, A4, A6], { verificar: cotizaciones() });

    const activos = porId(operaciones);
    expect(activos[A2.tradeId]).toMatchObject({ ticker: 'IWDA.AS', origin: 'automatico', via: 'catalogo', currency: 'EUR' });
    expect(activos[A3.tradeId]).toMatchObject({ ticker: 'MSFT', origin: 'automatico', via: 'mismoSimbolo' });
    expect(activos[A4.tradeId]).toBeNull();
    expect(activos[A6.tradeId]).toBeNull();
    expect(aprender).toEqual([]);
    expect(equivalenciasDe(U_PRO)).toEqual([rutaSimbolo(U_PRO, 'VUAA')]);
  });

  it('c: con mi SGLN → SGLN.L gana la mía sobre SGLD.L del catálogo', async () => {
    propia(U_PRO, 'SGLN', 'SGLN.L');

    const { operaciones } = await resolverActivos(U_PRO, [A7], { verificar: cotizaciones() });

    expect(operaciones[0].asset).toMatchObject({ ticker: 'SGLN.L', origin: 'memoria' });
  });

  it('una sola consulta de cotizaciones por tramo, con los tickers sin repetir', async () => {
    const verificar = cotizaciones();

    await resolverActivos(U_PRO, [A1, { ...A1, tradeId: 'x' }, A3, A4], { verificar });

    expect(verificar).toHaveBeenCalledTimes(1);
    expect(verificar.mock.calls[0][0].sort()).toEqual(['MSFT', 'VUAA.L']);
  });
});

describe('la memoria y el catálogo solo si cuadran con la bolsa — Escenarios 3, 6 y 7 (QA-03)', () => {
  it('a) U-LIFE sin memoria, A8 VUAA en IBIS → sin activo (VUAA.L del catálogo no cuadra)', async () => {
    const { operaciones } = await resolverActivos(U_LIFE, [{ ...A5, tradeId: '4419383208', accountId: 'U8880001' }], { verificar: cotizaciones() });

    expect(operaciones[0].asset).toBeNull();
    expect(equivalenciasDe(U_LIFE)).toEqual([]);
  });

  it('b) con el instrumento 900001001 ya aprendido, A5 (otro Conid) → sin activo', async () => {
    await memoriaRepo.saveInstrumentEquivalences(U_PRO, FORMATO_IBKR, [{ conid: '900001001', sourceSymbol: 'VUAA', resolvedSymbol: 'VUAA.L' }]);

    const { operaciones, aprender } = await resolverActivos(U_PRO, [A5], { verificar: cotizaciones() });

    expect(operaciones[0].asset).toBeNull();
    expect(aprender).toEqual([]);
  });

  it('c) solo M0, A5 en IBIS → sin activo; d) A1 en LSEETF → VUAA.L; e) A9 en SEHK → sin activo', async () => {
    const { operaciones } = await resolverActivos(U_PRO, [A5, A1, A9], { verificar: cotizaciones() });

    const activos = porId(operaciones);
    expect(activos[A5.tradeId]).toBeNull();
    expect(activos[A1.tradeId]).toMatchObject({ ticker: 'VUAA.L' });
    expect(activos[A9.tradeId]).toBeNull();
  });
});

describe('un activo que ya no existe no se usa — Escenario 8 (QA-05)', () => {
  it('a) M0 con VUAA.L que ya no existe → sin activo y sin aprender', async () => {
    const { operaciones, aprender } = await resolverActivos(U_PRO, [A1], { verificar: cotizaciones(['VUAA.L']) });

    expect(operaciones[0].asset).toBeNull();
    expect(aprender).toEqual([]);
  });

  it('b) G0 con IWDA.AS que ya no existe → sin activo', async () => {
    const { operaciones } = await resolverActivos(U_PRO, [A2], { verificar: cotizaciones(['IWDA.AS']) });

    expect(operaciones[0].asset).toBeNull();
  });
});

describe('lo aprendido fuera y el catálogo retirado — Escenarios 9 y 10 (QA-06, QA-07)', () => {
  it('a) tras importar un archivo que vincula CSPX → CSPX.L, A4 queda en CSPX.L «memoria»', async () => {
    propia(U_PRO, 'CSPX', 'CSPX.L');

    const { operaciones } = await resolverActivos(U_PRO, [A4], { verificar: cotizaciones() });

    expect(operaciones[0].asset).toMatchObject({ ticker: 'CSPX.L', origin: 'memoria' });
  });

  it('b) tras promover CSPX → CSPX.L en el catálogo, A4 queda en CSPX.L «automático»', async () => {
    global('CSPX', 'CSPX.L');

    const { operaciones } = await resolverActivos(U_PRO, [A4], { verificar: cotizaciones() });

    expect(operaciones[0].asset).toMatchObject({ ticker: 'CSPX.L', origin: 'automatico' });
  });

  it('una entrada retirada del catálogo ya no resuelve A2', async () => {
    global('IWDA', 'IWDA.AS', 'retired');

    const { operaciones } = await resolverActivos(U_PRO, [A2], { verificar: cotizaciones() });

    expect(operaciones[0].asset).toBeNull();
  });
});

describe('lo que no se resuelve ni se pregunta', () => {
  it('una opción no compatible queda sin activo y no se consulta', async () => {
    const verificar = cotizaciones();

    const { operaciones } = await resolverActivos(U_PRO, [OPCION], { verificar });

    expect(operaciones[0].asset).toBeNull();
    expect(verificar).not.toHaveBeenCalled();
  });

  it('DT-4: si el servicio de cotizaciones no responde, lanza y no aprende nada', async () => {
    const verificar = jest.fn().mockRejectedValue(new CotizacionesNoDisponibles('HTTP 503'));

    await expect(resolverActivos(U_PRO, [A1], { verificar })).rejects.toBeInstanceOf(CotizacionesNoDisponibles);
    expect(equivalenciasDe(U_PRO)).toEqual([rutaSimbolo(U_PRO, 'VUAA')]);
  });

  it('el resumen cuenta por origen solo las compatibles', async () => {
    const { operaciones } = await resolverActivos(U_PRO, [A1, A2, A4, OPCION], { verificar: cotizaciones() });

    expect(resumenDeResolucion(operaciones)).toEqual({ memoria: 1, automatico: 1, sinActivo: 1 });
  });
});

describe('la importación por archivo sigue usando la misma memoria — Escenario 13 (QA-11)', () => {
  it('getUserEquivalences devuelve solo la de símbolo aunque haya equivalencias por instrumento', async () => {
    await memoriaRepo.saveInstrumentEquivalences(U_PRO, FORMATO_IBKR, [{ conid: '900001001', sourceSymbol: 'VUAA', resolvedSymbol: 'VUAA.L' }]);

    const deLaImportacion = await memoriaRepo.getUserEquivalences(U_PRO, FORMATO_IBKR, ['VUAA', 'NVDA']);

    expect(deLaImportacion).toEqual({
      VUAA: { sourceSymbol: 'VUAA', resolvedSymbol: 'VUAA.L', assetType: 'etf', currency: 'USD', exchange: null, name: null, origin: 'user' },
    });
  });

  it('un símbolo puede tener varios instrumentos, uno por bolsa (RN-8.4-D)', async () => {
    await memoriaRepo.saveInstrumentEquivalences(U_PRO, FORMATO_IBKR, [
      { conid: '900001001', sourceSymbol: 'VUAA', resolvedSymbol: 'VUAA.L' },
      { conid: '900001005', sourceSymbol: 'vuaa', resolvedSymbol: 'VUAA.DE' },
      { conid: '', sourceSymbol: 'X', resolvedSymbol: 'X' },
    ]);

    const instrumentos = await memoriaRepo.getInstrumentSymbolsInMemory(U_PRO, FORMATO_IBKR, ['VUAA', 'IWDA']);
    const porConid = await memoriaRepo.getInstrumentEquivalences(U_PRO, FORMATO_IBKR, ['900001001', '900001005', '1']);

    expect(instrumentos).toEqual(new Map([['VUAA', new Set(['900001001', '900001005'])]]));
    expect([...porConid.keys()].sort()).toEqual(['900001001', '900001005']);
    expect(porConid.get('900001005')).toMatchObject({ resolvedSymbol: 'VUAA.DE' });
  });
});
