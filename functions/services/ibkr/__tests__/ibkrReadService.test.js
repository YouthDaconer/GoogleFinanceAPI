/**
 * HU 8.2.1 / HU 8.2.3 — Una lectura de operaciones de IBKR, de principio a fin.
 *
 * Firestore en memoria (el de `services/__tests__/support`); IBKR y Cloud KMS
 * simulados. Datos de `qa.md` de la 8.2.1: U-PRO con P1 y P2, conexión C1
 * (U1234567 → P1, U7654321 → P2) e informe R-1 (T1 a T7). De la 8.2.3: el
 * histórico H-1 (412 operaciones del 2022-01-01 al 2026-11-26).
 *
 * `leer()` hace lo que `startRead` y el *worker*: deja la lectura en cola y
 * corre sus tramos uno tras otro mientras el siguiente quede en cola (DT-2).
 *
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/qa.md
 * @see platform-docs/stories/8.2.3-historico-completo-ibkr/qa.md
 *
 * HU 8.3.1 — La relectura respeta lo decidido en la bandeja y lleva las
 * pendientes por cuenta en la lectura (RN-8.3-I, DT-3).
 *
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/qa.md
 *
 * HU 8.4.1 — El tramo resuelve el activo de cada operación. La base lleva la
 * memoria M0 del `qa.md` de la 8.4.1 (`VUAA` → `VUAA.L`, enseñada al importar un
 * archivo) y el servicio de cotizaciones simulado: por defecto existe todo lo
 * que se pregunta.
 *
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/qa.md
 */

jest.mock('../../firebaseAdmin', () => ({
  firestore: () => require('../../__tests__/support/firestoreEnMemoria').db,
}));

const mockObtenerInforme = jest.fn();
jest.mock('../ibkrFlexClient', () => {
  const real = jest.requireActual('../ibkrFlexClient');
  return { ...real, obtenerInforme: (...args) => mockObtenerInforme(...args) };
});

const mockDescifrarToken = jest.fn();
jest.mock('../ibkrTokenVault', () => ({ descifrarToken: (...args) => mockDescifrarToken(...args) }));

// La regla del plan vigente es la de `validateFeatureAccess`; aquí manda la
// copia de la suscripción del usuario de prueba (HU 8.2.3, DT-8).
jest.mock('../../helpers/subscriptionValidator', () => ({
  effectiveFeaturesOf: async (subscription) => (subscription && subscription.features) || {},
}));

const mockTickersQueExisten = jest.fn();
jest.mock('../ibkrTickerCheck', () => {
  const real = jest.requireActual('../ibkrTickerCheck');
  return { ...real, tickersQueExisten: (...args) => mockTickersQueExisten(...args) };
});

/** Cotizaciones donde existe todo lo que se pregunta, como ETF en USD. */
const existeTodo = async (tickers) => new Map(tickers.map((t) => [t.toUpperCase(), { ticker: t.toUpperCase(), assetType: 'etf', currency: 'USD' }]));

const { store } = require('../../__tests__/support/firestoreEnMemoria');
const { IbkrFlexError } = require('../ibkrFlexClient');
const { ejecutarTramo } = require('../ibkrReadService');
const { esLanzamiento, FUNCTION_CONFIG } = require('../ibkrReadWorker');
const { tramosDeLectura, ultimoDiaPublicado } = require('../ibkrConnectionRules');
const lecturasRepo = require('../ibkrReadsRepository');
const bandeja = require('../ibkrInboxRules');

const T_A = '100000000000000000006666';
const UID = 'u-pro';
const C1 = 'c1';
const AHORA = new Date('2026-11-27T16:00:00.000Z');

// ---------------------------------------------------------------------------
// Informe R-1 de qa.md, tal como lo entrega IBKR
// ---------------------------------------------------------------------------

const R1 = [
  { tradeID: '4419382701', accountId: 'U1234567', symbol: 'VOO', listingExchange: 'ARCA', assetCategory: 'STK', buySell: 'BUY', quantity: '3', tradePrice: '512.4371', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261124', tradeTime: '103105' },
  { tradeID: '4419382702', accountId: 'U1234567', symbol: 'VOO', listingExchange: 'ARCA', assetCategory: 'STK', buySell: 'BUY', quantity: '2', tradePrice: '512.44', ibCommission: '-0.35', ibCommissionCurrency: 'USD', tradeDate: '20261124', tradeTime: '103106' },
  { tradeID: '4419382711', accountId: 'U1234567', symbol: 'MSFT', listingExchange: 'NASDAQ', assetCategory: 'STK', buySell: 'SELL', quantity: '-4', tradePrice: '421.05', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261103', tradeTime: '140200' },
  { tradeID: '4419382712', accountId: 'U1234567', symbol: 'MSFT', listingExchange: 'NASDAQ', assetCategory: 'STK', buySell: 'BUY', quantity: '4', tradePrice: '421.05', ibCommission: '1.00', ibCommissionCurrency: 'USD', tradeDate: '20261110', tradeTime: '110200', origTradeID: '4419382711' },
  { tradeID: '4419382720', accountId: 'U1234567', symbol: 'AAPL 20DEC26 250 C', listingExchange: 'CBOE', assetCategory: 'OPT', buySell: 'SELL', quantity: '-1', tradePrice: '3.10', ibCommission: '-0.65', ibCommissionCurrency: 'USD', tradeDate: '20261112', tradeTime: '144700' },
  { tradeID: '4419382730', accountId: 'U7654321', symbol: 'VUAA', listingExchange: 'LSEETF', assetCategory: 'STK', buySell: 'BUY', quantity: '10', tradePrice: '104.88', ibCommission: '-1.70', ibCommissionCurrency: 'GBP', tradeDate: '20261118', tradeTime: '090500' },
  { tradeID: '4419382740', accountId: 'U1234567', symbol: 'NVDA', listingExchange: 'NASDAQ', assetCategory: 'STK', buySell: 'BUY', quantity: '1', tradePrice: '181.2', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261120', tradeTime: '195800' },
];

const fila = (f) => {
  const atributos = {
    currency: 'USD', conid: '1', isin: 'US0', ibOrderID: `o${f.tradeID}`, ibExecID: `e${f.tradeID}`, origTradeID: '',
    levelOfDetail: 'EXECUTION', ...f,
  };
  return `<Trade ${Object.entries(atributos).filter(([, v]) => v !== undefined).map(([k, v]) => `${k}="${v}"`).join(' ')} />`;
};

/** Un informe con las filas dadas, agrupadas por cuenta. */
const informe = (filas, { desde = '20260829', hasta = '20261126', cuentas } = {}) => {
  const lista = cuentas || [...new Set(filas.map((f) => f.accountId))];
  const estados = lista.map((cuenta) => `<FlexStatement accountId="${cuenta}" fromDate="${desde}" toDate="${hasta}"><Trades>${filas.filter((f) => f.accountId === cuenta).map(fila).join('')}</Trades></FlexStatement>`);
  return { formato: 'xml', contenido: `<FlexQueryResponse><FlexStatements>${estados.join('')}</FlexStatements></FlexQueryResponse>` };
};

// ---------------------------------------------------------------------------
// Datos base
// ---------------------------------------------------------------------------

const doc = (ruta) => store.docs.get(ruta);
const operacionesLeidas = () => [...store.docs.keys()]
  .filter((ruta) => ruta.startsWith(`ibkrReads/${C1}/trades/`))
  .map((ruta) => store.docs.get(ruta));
const porId = () => Object.fromEntries(operacionesLeidas().map((o) => [o.tradeId, o]));

function sembrar({ accounts, expiresOn = '2030-01-01', extra = {} } = {}) {
  store.docs.clear();
  store.docs.set('portfolioAccounts/P1', { userId: UID, name: 'Broker USD', isActive: true });
  store.docs.set('portfolioAccounts/P2', { userId: UID, name: 'Broker EUR', isActive: true });
  store.docs.set(`ibkrConnections/${UID}`, {
    userId: UID,
    connections: {
      [C1]: {
        queryId: '900001',
        tokenLast4: '6666',
        expiresOn,
        accounts: accounts || [
          { accountId: 'U1234567', portfolioAccountId: 'P1' },
          { accountId: 'U7654321', portfolioAccountId: 'P2' },
        ],
        ...extra,
      },
    },
  });
  store.docs.set(`ibkrSecrets/${C1}`, { userId: UID, tokenCiphertext: 'cifrado', kmsKey: 'llave' });
  store.docs.set(`userData/${UID}`, { subscription: { planId: 'pro', features: { hasBrokerSync: true } } });
  // HU 8.4.1, M0: lo que el usuario enseñó al importar un archivo de IBKR.
  store.docs.set(`userData/${UID}/tickerEquivalences/broker:interactive_brokers::VUAA`, {
    sourceSymbol: 'VUAA', resolvedSymbol: 'VUAA.L', assetType: 'etf', currency: 'USD', sourceFormatId: 'broker:interactive_brokers',
  });
}

const HOY = '2026-11-27';
const sinEsperar = async () => {};

let contador = 0;
/**
 * Deja una lectura en cola, como `startRead`, y corre sus tramos como el
 * *worker*: uno por cada vez que el anterior deja el siguiente en cola.
 *
 * @param {string} [desde]
 * @param {{antesDelTramo?: (chunkIndex: number) => Promise<void>|void, esperar?: Function}} [opciones]
 *   `antesDelTramo`: lo que pasa entre dos tramos (desconectar, renovar…).
 */
async function leer(desde = '2026-08-29', { antesDelTramo, esperar = sinEsperar } = {}) {
  contador += 1;
  const readId = `r${contador}`;
  const to = ultimoDiaPublicado(HOY);
  const anterior = doc(`ibkrReads/${C1}`) || {};
  store.docs.set(`ibkrReads/${C1}`, {
    lastSuccess: null, accountsInQuery: [], summary: null, ...anterior,
    userId: UID, connectionId: C1, readId, status: 'enCola', from: desde, to,
    chunkIndex: 0, chunkCount: tramosDeLectura(desde, to).length, readUntil: null, count: 0,
    requestedAt: AHORA.toISOString(), heartbeatAt: AHORA.toISOString(), startedAt: null, finishedAt: null, error: null,
  });

  const resultados = [];
  for (;;) {
    let actual = doc(`ibkrReads/${C1}`);
    if (!actual || actual.readId !== readId || actual.status !== 'enCola') break;
    if (antesDelTramo) await antesDelTramo(actual.chunkIndex);
    actual = doc(`ibkrReads/${C1}`);
    if (!actual || actual.readId !== readId || actual.status !== 'enCola') break;
    resultados.push(await ejecutarTramo(
      { userId: UID, connectionId: C1, readId, from: desde, to, chunkIndex: actual.chunkIndex, readUntil: actual.readUntil },
      { ahora: () => AHORA, esperar },
    ));
  }
  return { resultado: resultados[resultados.length - 1], resultados, lectura: doc(`ibkrReads/${C1}`) };
}

beforeEach(() => {
  sembrar();
  mockObtenerInforme.mockReset();
  mockDescifrarToken.mockReset();
  mockDescifrarToken.mockResolvedValue(T_A);
  mockTickersQueExisten.mockReset();
  mockTickersQueExisten.mockImplementation(existeTodo);
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(console, 'warn').mockImplementation(() => {});
  jest.spyOn(console, 'error').mockImplementation(() => {});
});

afterEach(() => jest.restoreAllMocks());

// ---------------------------------------------------------------------------

describe('leer — HU 8.2.1 Escenario 1 (QA-01)', () => {
  it('lee R-1 desde 2026-08-29: guarda las 7 y cierra con la última lectura', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));

    const { resultado, lectura } = await leer();

    expect(resultado).toEqual({ desenlace: 'terminada', cantidad: 7 });
    expect(operacionesLeidas()).toHaveLength(7);
    expect(lectura).toMatchObject({
      status: 'terminada',
      error: null,
      accountsInQuery: ['U1234567', 'U7654321'],
      lastSuccess: { at: AHORA.toISOString(), from: '2026-08-29', to: '2026-11-26', count: 7 },
    });
  });

  it('pide el informe con el token descifrado y la consulta de la conexión, una sola vez', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));

    await leer();

    expect(mockDescifrarToken).toHaveBeenCalledWith('cifrado');
    expect(mockObtenerInforme).toHaveBeenCalledTimes(1);
    expect(mockObtenerInforme.mock.calls[0][0]).toMatchObject({ token: T_A, queryId: '900001' });
  });

  it('no registra ninguna transacción ni toca activos ni saldos', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));
    const antes = JSON.stringify([doc('portfolioAccounts/P1'), doc('portfolioAccounts/P2')]);

    await leer();

    const rutas = [...store.docs.keys()];
    expect(rutas.some((r) => r.startsWith('transactions/') || r.startsWith('assets/'))).toBe(false);
    expect(JSON.stringify([doc('portfolioAccounts/P1'), doc('portfolioAccounts/P2')])).toBe(antes);
  });

  it('guarda cada operación en el formato único, con su clave de orden', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));

    await leer();

    expect(porId()['4419382711']).toMatchObject({
      tradeId: '4419382711', side: 'venta', quantity: 4, commission: 1, tradeDate: '2026-11-03', tradeTime: '14:02:00',
      sortKey: '2026-11-03 14:02:00 00000000004419382711', lastReadAt: AHORA.toISOString(),
    });
  });

  it('QA-05: desde hoy, IBKR aún no publicó nada: termina con 0 operaciones', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));

    const { resultado, lectura } = await leer('2026-11-27');

    expect(resultado).toEqual({ desenlace: 'terminada', cantidad: 0 });
    expect(lectura.lastSuccess).toMatchObject({ from: '2026-11-27', count: 0 });
  });

  it('sin periodo en el informe, la lectura llega hasta ayer', async () => {
    const sinPeriodo = informe(R1);
    sinPeriodo.contenido = sinPeriodo.contenido.replace(/ fromDate="\d+" toDate="\d+"/g, '');
    mockObtenerInforme.mockResolvedValue(sinPeriodo);

    const { lectura } = await leer();

    expect(lectura.lastSuccess.to).toBe('2026-11-26');
  });
});

describe('qué se lee — HU 8.2.1 RN-8.2-A (QA-03)', () => {
  it('fila 1: con U7654321 en «no sincronizar» se guardan 6 (sin T6)', async () => {
    sembrar({ accounts: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: null }] });
    mockObtenerInforme.mockResolvedValue(informe(R1));

    const { resultado } = await leer();

    expect(resultado.cantidad).toBe(6);
    expect(porId()['4419382730']).toBeUndefined();
  });

  it('solo desde la fecha elegida: desde 2026-11-15 quedan T1, T2, T6 y T7', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));

    await leer('2026-11-15');

    expect(Object.keys(porId()).sort()).toEqual(['4419382701', '4419382702', '4419382730', '4419382740']);
  });
});

describe('releer no duplica — HU 8.2.1 RN-8.2-G (QA-04)', () => {
  it('fila 1: releer R-1 deja las mismas 7', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));
    await leer();

    await leer();

    expect(operacionesLeidas()).toHaveLength(7);
  });

  it('fila 2: desde 2026-11-15, T1 se actualiza a 1.05, T8 se añade y T3-T5 se conservan', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));
    await leer();
    const segunda = [
      { ...R1[0], ibCommission: '-1.05' }, R1[1], R1[5], R1[6],
      { ...R1[0], tradeID: '4419382750', quantity: '1', tradeDate: '20261126', tradeTime: '100000' },
    ];
    mockObtenerInforme.mockResolvedValue(informe(segunda));

    const { lectura } = await leer('2026-11-15');

    const operaciones = porId();
    expect(Object.keys(operaciones)).toHaveLength(8);
    expect(operaciones['4419382701'].commission).toBe(1.05);
    expect(operaciones['4419382750']).toMatchObject({ symbol: 'VOO', side: 'compra', quantity: 1 });
    expect(operaciones['4419382711']).toBeDefined();
    expect(lectura.lastSuccess).toMatchObject({ from: '2026-11-15', count: 5 });
  });
});

describe('IBKR falla en el único tramo — HU 8.2.1 QA-06, ahora «incompleta» (HU 8.2.3, DT-6)', () => {
  beforeEach(async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));
    await leer();
  });

  it.each([
    ['ibkrNoDisponible', 1003],
    ['ibkrNoDisponible', null],
    ['informeEnGeneracion', 1019],
    ['demasiadasPeticiones', 1018],
    ['demasiadosIntentos', 1025],
  ])('%s (%s): no guarda nada y la última lectura sigue siendo la de QA-01', async (causa, codigo) => {
    mockObtenerInforme.mockReset();
    mockObtenerInforme.mockRejectedValue(new IbkrFlexError(causa, codigo));
    const antes = JSON.stringify(operacionesLeidas());

    const { resultado, lectura } = await leer();

    expect(resultado).toEqual({ desenlace: 'incompleta', causa });
    expect(JSON.stringify(operacionesLeidas())).toBe(antes);
    expect(lectura).toMatchObject({ status: 'incompleta', readUntil: null, error: { causa, codigoIbkr: codigo } });
    expect(lectura.lastSuccess).toMatchObject({ from: '2026-08-29', count: 7 });
    // Sin reintentos automáticos: una sola consulta por lectura.
    expect(mockObtenerInforme).toHaveBeenCalledTimes(1);
  });

  it('un fallo de IBKR que no es del token no toca la conexión', async () => {
    mockObtenerInforme.mockRejectedValue(new IbkrFlexError('demasiadasPeticiones', 1018));

    await leer();

    expect(doc(`ibkrConnections/${UID}`).connections[C1].tokenRejectedAt).toBeUndefined();
  });
});

describe('token rechazado — HU 8.2.1 Escenario 5 (QA-07)', () => {
  it.each([
    ['tokenVencido', 1012],
    ['tokenInvalido', 1015],
  ])('%s (%s): no guarda nada y la conexión pasa a «requiere renovar»', async (causa, codigo) => {
    mockObtenerInforme.mockRejectedValue(new IbkrFlexError(causa, codigo));

    const { lectura } = await leer();

    expect(lectura.status).toBe('fallida');
    expect(lectura.error).toEqual({ causa, codigoIbkr: codigo });
    expect(operacionesLeidas()).toHaveLength(0);
    expect(doc(`ibkrConnections/${UID}`).connections[C1].tokenRejectedAt).toBe(AHORA.toISOString());
  });
});

describe('la consulta no sirve — HU 8.2.1 RN-8.2-D, DT-2 y DT-3', () => {
  it('QA-08: agrupada por orden no guarda nada y la conexión sigue activa', async () => {
    mockObtenerInforme.mockResolvedValue({
      formato: 'xml',
      contenido: '<FlexQueryResponse><FlexStatements><FlexStatement accountId="U1234567" fromDate="20260829" toDate="20261126"><Trades><Order accountId="U1234567" symbol="VOO" quantity="5" levelOfDetail="ORDER" /></Trades></FlexStatement></FlexStatements></FlexQueryResponse>',
    });

    const { lectura } = await leer();

    expect(lectura.error).toEqual({ causa: 'agrupadaPorOrden' });
    expect(operacionesLeidas()).toHaveLength(0);
    expect(doc(`ibkrConnections/${UID}`).connections[C1].tokenRejectedAt).toBeUndefined();
  });

  it('DT-2: si la consulta empieza después de la fecha elegida, no guarda nada y dice desde cuándo', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1, { desde: '20260915' }));

    const { lectura } = await leer('2026-08-29');

    expect(lectura.error).toEqual({ causa: 'periodoInsuficiente', queryFrom: '2026-09-15' });
    expect(operacionesLeidas()).toHaveLength(0);
  });

  it('DT-2: si la consulta cubre la fecha elegida, lee normal', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1, { desde: '20260915' }));

    const { resultado } = await leer('2026-09-15');

    expect(resultado.desenlace).toBe('terminada');
  });

  it('DT-3: un formato de fecha que no se reconoce no guarda nada', async () => {
    mockObtenerInforme.mockResolvedValue(informe([{ ...R1[0], tradeDate: '11/24/2026' }]));

    const { lectura } = await leer();

    expect(lectura.error).toEqual({ causa: 'formatoDeFecha' });
    expect(operacionesLeidas()).toHaveLength(0);
  });

  it('una consulta en CSV no guarda nada', async () => {
    mockObtenerInforme.mockResolvedValue({ formato: 'noXml' });

    const { lectura } = await leer();

    expect(lectura.error).toEqual({ causa: 'formatoNoXml' });
  });

  it('una consulta a la que le quitaron un campo lista lo que falta', async () => {
    mockObtenerInforme.mockResolvedValue(informe([{ ...R1[0], ibExecID: undefined }]));

    const { lectura } = await leer();

    expect(lectura.error).toEqual({ causa: 'consultaIncompleta', faltantes: [{ tipo: 'campo', nombre: 'IB Execution ID' }] });
  });
});

describe('cuentas nuevas — HU 8.2.1 RN-8.2.1-E (QA-16)', () => {
  const conNueva = [...R1, { ...R1[0], tradeID: '4419383001', accountId: 'U5550002' }];

  it('paso 1: la operación de U5550002 no se lee y la conexión la marca como nueva', async () => {
    mockObtenerInforme.mockResolvedValue(informe(conNueva));

    const { lectura } = await leer();

    expect(porId()['4419383001']).toBeUndefined();
    expect(lectura.accountsInQuery).toEqual(['U1234567', 'U7654321', 'U5550002']);
    expect(doc(`ibkrConnections/${UID}`).connections[C1].newAccounts).toEqual(['U5550002']);
  });

  it('paso 4: marcada «no sincronizar», el aviso desaparece y sigue sin leerse', async () => {
    sembrar({
      accounts: [
        { accountId: 'U1234567', portfolioAccountId: 'P1' },
        { accountId: 'U7654321', portfolioAccountId: 'P2' },
        { accountId: 'U5550002', portfolioAccountId: null },
      ],
    });
    mockObtenerInforme.mockResolvedValue(informe(conNueva));

    await leer();

    expect(porId()['4419383001']).toBeUndefined();
    expect(doc(`ibkrConnections/${UID}`).connections[C1].newAccounts).toEqual([]);
  });
});

describe('una lectura a la vez — HU 8.2.1 RN-8.2.1-B (QA-09, QA-10)', () => {
  it('si la lectura ya no es la vigente, se descarta sin pedir nada a IBKR', async () => {
    store.docs.set(`ibkrReads/${C1}`, { userId: UID, readId: 'otra', status: 'enCola', from: '2026-08-29' });

    const resultado = await ejecutarTramo(
      { userId: UID, connectionId: C1, readId: 'vieja', from: '2026-08-29', to: '2026-11-26', chunkIndex: 0 },
      { ahora: () => AHORA, esperar: sinEsperar },
    );

    expect(resultado).toEqual({ desenlace: 'descartada' });
    expect(mockObtenerInforme).not.toHaveBeenCalled();
  });

  it('si otra lectura la reemplazó mientras IBKR respondía, no guarda nada encima', async () => {
    mockObtenerInforme.mockImplementation(async () => {
      store.docs.set(`ibkrReads/${C1}`, { ...doc(`ibkrReads/${C1}`), readId: 'nueva', status: 'enCola' });
      return informe(R1);
    });

    const { resultado, lectura } = await leer();

    expect(resultado).toEqual({ desenlace: 'descartada' });
    expect(operacionesLeidas()).toHaveLength(0);
    expect(lectura.readId).toBe('nueva');
  });
});

describe('conexión no utilizable — HU 8.2.1 RN-8.2-J (QA-11)', () => {
  it.each([
    ['vencida', { expiresOn: '2026-11-01' }],
    ['token rechazado', { extra: { tokenRejectedAt: '2026-11-20T00:00:00.000Z' } }],
    ['sin cuentas asignadas', { accounts: [{ accountId: 'U1234567', portfolioAccountId: null }] }],
  ])('%s: falla sin pedir nada a IBKR', async (_caso, opciones) => {
    sembrar(opciones);

    const { lectura } = await leer();

    expect(lectura.error.causa).toBe('conexionNoUtilizable');
    expect(mockObtenerInforme).not.toHaveBeenCalled();
  });

  it('si la conexión se desconectó, falla sin pedir nada a IBKR', async () => {
    store.docs.set(`ibkrConnections/${UID}`, { userId: UID, connections: {} });

    const { lectura } = await leer();

    expect(lectura.error.causa).toBe('conexionNoUtilizable');
    expect(mockObtenerInforme).not.toHaveBeenCalled();
  });
});

describe('el token sigue siendo un secreto — HU 8.2.1 RN-8.2-L (QA-13)', () => {
  const registros = () => [console.log, console.warn, console.error]
    .flatMap((fn) => fn.mock.calls.map((args) => args.join(' ')))
    .join('\n');

  it('un error inesperado con el token en el mensaje no lo deja en registros ni en la lectura', async () => {
    mockObtenerInforme.mockRejectedValue(new Error(`fallo en https://x/SendRequest?t=${T_A}&q=900001`));

    const { lectura } = await leer();

    expect(lectura.error).toEqual({ causa: 'errorInterno' });
    expect(registros()).not.toContain(T_A);
    expect(JSON.stringify([...store.docs.values()])).not.toContain(T_A);
  });

  it.each([
    ['tokenInvalido', 1015],
    ['demasiadasPeticiones', 1018],
  ])('con %s (%s) el token no aparece en ningún registro ni documento', async (causa, codigo) => {
    mockObtenerInforme.mockRejectedValue(new IbkrFlexError(causa, codigo, 'http:403'));

    await leer();

    expect(registros()).not.toContain(T_A);
    expect(JSON.stringify([...store.docs.values()])).not.toContain(T_A);
  });

  it('una lectura buena tampoco lo guarda', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));

    await leer();

    expect(registros()).not.toContain(T_A);
    expect(JSON.stringify([...store.docs.values()])).not.toContain(T_A);
  });
});

describe('cada operación se guarda con su estado — HU 8.2.2 (QA-01, RN-8.2.2-B)', () => {
  it('R-1: T4 y T6 requieren revisión, T5 no es compatible y las otras cuatro están listas', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));

    await leer();

    const leidas = porId();
    expect(leidas['4419382712']).toMatchObject({ status: 'requiereRevision', reasons: [{ code: 'anula', tradeId: '4419382711' }] });
    expect(leidas['4419382720']).toMatchObject({ status: 'noCompatible', reasons: [{ code: 'tipoDeActivo', assetClass: 'OPT' }] });
    expect(leidas['4419382730']).toMatchObject({
      status: 'requiereRevision', reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
    });
    ['4419382701', '4419382702', '4419382711', '4419382740'].forEach((tradeId) => {
      expect(leidas[tradeId]).toMatchObject({ status: 'lista', reasons: [] });
    });
  });

  it('QA-06: releer desde 2026-11-15 con T6 en USD y T7 en CAD recalcula los dos estados', async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));
    await leer();
    const releido = R1.map((f) => {
      if (f.tradeID === '4419382730') return { ...f, ibCommissionCurrency: 'USD' };
      if (f.tradeID === '4419382740') return { ...f, ibCommissionCurrency: 'CAD' };
      return f;
    });
    mockObtenerInforme.mockResolvedValue(informe(releido));

    await leer('2026-11-15');

    const leidas = porId();
    expect(leidas['4419382730']).toMatchObject({ status: 'lista', reasons: [] });
    expect(leidas['4419382740']).toMatchObject({
      status: 'requiereRevision', reasons: [{ code: 'comisionEnOtraDivisa', currency: 'CAD' }],
    });
    // Las que la relectura no trae conservan el estado que tenían.
    expect(leidas['4419382712'].status).toBe('requiereRevision');
    expect(leidas['4419382720'].status).toBe('noCompatible');
  });
});

describe('ibkrReadWorker — HU 8.2.1 DT-1 y HU 8.2.3 DT-2', () => {
  it('escucha ibkrReads/{connectionId}, sin reintentos, 300 s por tramo y con el token de servicio para el relevo', () => {
    expect(FUNCTION_CONFIG).toMatchObject({
      document: 'ibkrReads/{connectionId}', retry: false, minInstances: 0, timeoutSeconds: 300,
    });
    expect(FUNCTION_CONFIG.secrets).toHaveLength(1);
  });

  it.each([
    ['una lectura nueva en cola', null, { status: 'enCola', readId: 'r1' }, true],
    ['otra lectura en cola tras una terminada', { status: 'terminada', readId: 'r1' }, { status: 'enCola', readId: 'r2' }, true],
    ['el propio paso a leyendo', { status: 'enCola', readId: 'r1' }, { status: 'leyendo', readId: 'r1' }, false],
    ['el cierre de la lectura', { status: 'leyendo', readId: 'r1' }, { status: 'terminada', readId: 'r1' }, false],
    ['el borrado al desconectar', { status: 'terminada', readId: 'r1' }, null, false],
    ['HU 8.2.3: el siguiente tramo en cola', { status: 'leyendo', readId: 'r1', chunkIndex: 1 }, { status: 'enCola', readId: 'r1', chunkIndex: 2 }, true],
    ['HU 8.2.3: un evento repetido del mismo tramo', { status: 'enCola', readId: 'r1', chunkIndex: 2 }, { status: 'enCola', readId: 'r1', chunkIndex: 2 }, false],
  ])('%s → %s', (_caso, antes, despues, esperado) => {
    expect(esLanzamiento(antes, despues)).toBe(esperado);
  });
});

// ---------------------------------------------------------------------------
// HU 8.2.3 — Histórico completo en tramos
// @see platform-docs/stories/8.2.3-historico-completo-ibkr/qa.md
// ---------------------------------------------------------------------------

const DESDE_H1 = '2022-01-01';
const TRAMOS_H1 = tramosDeLectura(DESDE_H1, '2026-11-26');
const T_B = '200000000000000000007777';

/** `YYYY-MM-DD` + n días. */
const masDias = (fecha, n) => new Date(Date.parse(`${fecha}T00:00:00Z`) + n * 86_400_000).toISOString().slice(0, 10);
const compacta = (fecha) => fecha.replace(/-/g, '');

/**
 * Histórico H-1 de qa.md: 412 operaciones del 2022-01-01 al 2026-11-26, con una
 * el último día de cada tramo y otra el primero del siguiente, y el
 * 2024-02-29 y el 2024-12-31.
 */
const H1 = (() => {
  const fechas = [
    ...TRAMOS_H1.slice(0, -1).flatMap((t) => [t.hasta, masDias(t.hasta, 1)]),
    '2024-02-29', '2024-12-31',
  ];
  const resto = 412 - fechas.length;
  for (let i = 0; i < resto; i += 1) fechas.push(masDias(DESDE_H1, Math.floor((i * 1790) / (resto - 1))));
  return fechas.map((fecha, i) => ({
    tradeID: String(5000000000 + i),
    accountId: i % 2 === 0 ? 'U1234567' : 'U7654321',
    symbol: 'VOO', listingExchange: 'ARCA', assetCategory: 'STK', buySell: 'BUY', quantity: '1', tradePrice: '400.5',
    ibCommission: '-1', ibCommissionCurrency: 'USD', tradeDate: compacta(fecha), tradeTime: '100000',
  }));
})();

const enTramo = (tramo) => H1.filter((f) => f.tradeDate >= compacta(tramo.desde) && f.tradeDate <= compacta(tramo.hasta));
const hastaElTramo = (n) => TRAMOS_H1.slice(0, n).reduce((suma, t) => suma + enTramo(t).length, 0);

/** IBKR responde H-1 con el periodo pedido; `fallar(n)` da el error del tramo n (desde 1). */
function ibkrConH1({ fallar = () => null } = {}) {
  let tramo = 0;
  mockObtenerInforme.mockImplementation(async ({ periodo }) => {
    tramo += 1;
    const error = fallar(tramo);
    if (error) throw error;
    return informe(enTramo(periodo), {
      desde: compacta(periodo.desde), hasta: compacta(periodo.hasta), cuentas: ['U1234567', 'U7654321'],
    });
  });
}

const periodosPedidos = () => mockObtenerInforme.mock.calls.map(([args]) => args.periodo);

describe('leo varios años — HU 8.2.3 Escenario 1, RN-8.2-C (QA-01)', () => {
  it('desde 2022-01-01: 5 informes con los periodos de los tramos, del más antiguo al más reciente', async () => {
    ibkrConH1();

    await leer(DESDE_H1);

    expect(periodosPedidos()).toEqual(TRAMOS_H1);
    expect(TRAMOS_H1).toHaveLength(5);
  });

  it('queda completa con 412 operaciones, su resumen y sin duplicados en las fronteras', async () => {
    ibkrConH1();

    const { resultado, lectura } = await leer(DESDE_H1);

    expect(resultado).toEqual({ desenlace: 'terminada', cantidad: 412 });
    expect(operacionesLeidas()).toHaveLength(412);
    expect(lectura).toMatchObject({
      status: 'terminada', readUntil: '2026-11-26', count: 412, error: null,
      lastSuccess: { at: AHORA.toISOString(), from: DESDE_H1, to: '2026-11-26', count: 412 },
      summary: { total: 412, lista: 412, requiereRevision: 0, noCompatible: 0, descartada: 0 },
    });
    const fronteras = TRAMOS_H1.slice(0, -1).flatMap((t) => [t.hasta, masDias(t.hasta, 1)]);
    fronteras.forEach((fecha) => {
      expect(operacionesLeidas().filter((o) => o.tradeDate === fecha).length).toBeGreaterThanOrEqual(1);
    });
    expect(new Set(operacionesLeidas().map((o) => o.tradeId)).size).toBe(412);
  });

  it('no toca transacciones, activos ni saldos y no deja la instantánea al terminar', async () => {
    ibkrConH1();

    await leer(DESDE_H1);

    const rutas = [...store.docs.keys()];
    expect(rutas.filter((r) => /^(transactions|assets|portfolioAccounts\/P\d\/)/.test(r))).toEqual([]);
    expect(doc(`portfolioAccounts/P1`)).toEqual({ userId: UID, name: 'Broker USD', isActive: true });
    expect(doc(`ibkrReads/${C1}/private/snapshot`)).toBeUndefined();
  });

  it('releer el histórico completo no duplica', async () => {
    ibkrConH1();
    await leer(DESDE_H1);

    const { lectura } = await leer(DESDE_H1);

    expect(operacionesLeidas()).toHaveLength(412);
    expect(lectura.count).toBe(412);
  });
});

describe('la lectura sigue sin mí — HU 8.2.3 Escenario 3 (QA-03)', () => {
  it('entre tramos la lectura queda en cola con el periodo leído hasta ahora (tramo 2 de 5 terminado)', async () => {
    ibkrConH1();
    let progreso = null;

    await leer(DESDE_H1, {
      antesDelTramo: (chunkIndex) => {
        if (chunkIndex === 2) progreso = { ...doc(`ibkrReads/${C1}`) };
      },
    });

    expect(progreso).toMatchObject({
      status: 'enCola', chunkIndex: 2, chunkCount: 5, readUntil: '2023-12-29', count: hastaElTramo(2),
    });
    expect(Date.parse(progreso.heartbeatAt)).toBe(AHORA.getTime());
  });
});

describe('falla un tramo — HU 8.2.3 Escenario 5, RN-8.2.3-A (QA-05)', () => {
  it.each([
    ['1001', new IbkrFlexError('ibkrNoDisponible', 1001), 'ibkrNoDisponible'],
    ['página HTML en lugar del informe', new IbkrFlexError('ibkrNoDisponible', null, 'informeIrreconocible'), 'ibkrNoDisponible'],
    ['1019 durante más de 60 s', new IbkrFlexError('informeEnGeneracion', 1019), 'informeEnGeneracion'],
    ['sin respuesta', new IbkrFlexError('ibkrNoDisponible', null, 'red:TimeoutError'), 'ibkrNoDisponible'],
  ])('%s en el tramo 3: incompleta hasta el 2023-12-29, conserva los tramos 1 y 2 y no pide el 4 ni el 5', async (_caso, error, causa) => {
    ibkrConH1({ fallar: (n) => (n === 3 ? error : null) });

    const { resultado, lectura } = await leer(DESDE_H1);

    expect(resultado).toMatchObject({ desenlace: 'incompleta', causa });
    expect(lectura).toMatchObject({ status: 'incompleta', readUntil: '2023-12-29', count: hastaElTramo(2), lastSuccess: null });
    expect(lectura.error.causa).toBe(causa);
    expect(operacionesLeidas()).toHaveLength(hastaElTramo(2));
    expect(mockObtenerInforme).toHaveBeenCalledTimes(3);
    expect(doc(`ibkrReads/${C1}/private/snapshot`)).toBeUndefined();
  });

  it('volver a leer con IBKR ya normal completa las 412, sin duplicados', async () => {
    ibkrConH1({ fallar: (n) => (n === 3 ? new IbkrFlexError('ibkrNoDisponible', 1001) : null) });
    await leer(DESDE_H1);
    mockObtenerInforme.mockReset();
    ibkrConH1();

    const { lectura } = await leer(DESDE_H1);

    expect(lectura).toMatchObject({ status: 'terminada', count: 412, error: null });
    expect(operacionesLeidas()).toHaveLength(412);
  });
});

describe('años anteriores a la cuenta — HU 8.2.3 T20 (IBKR da 1003 a un tramo sin extracto)', () => {
  /** La cuenta abrió en 2024: IBKR da 1003 a los tramos 1 y 2 (2022 y 2023). */
  const sinExtractoAntesDe2024 = (n) => (n <= 2 ? new IbkrFlexError('ibkrNoDisponible', 1003) : null);

  it('salta 2022 y 2023 sin marcar nada como leído y sigue con el tramo 3', async () => {
    ibkrConH1({ fallar: sinExtractoAntesDe2024 });
    let progreso = null;

    await leer(DESDE_H1, {
      antesDelTramo: (chunkIndex) => {
        if (chunkIndex === 2) progreso = { ...doc(`ibkrReads/${C1}`) };
      },
    });

    expect(progreso).toMatchObject({ status: 'enCola', chunkIndex: 2, readUntil: null, count: 0, error: null });
  });

  it('termina completa con lo de 2024 en adelante y pidió los 5 tramos', async () => {
    ibkrConH1({ fallar: sinExtractoAntesDe2024 });
    const desde2024 = H1.filter((f) => f.tradeDate >= compacta(TRAMOS_H1[2].desde)).length; // el tramo 3 empieza el sábado 2023-12-30

    const { resultados, lectura } = await leer(DESDE_H1);

    expect(resultados.map((r) => r.desenlace)).toEqual(['siguiente', 'siguiente', 'siguiente', 'siguiente', 'terminada']);
    expect(lectura).toMatchObject({ status: 'terminada', readUntil: '2026-11-26', count: desde2024, error: null });
    expect(operacionesLeidas()).toHaveLength(desde2024);
    expect(mockObtenerInforme).toHaveBeenCalledTimes(5);
    expect(doc(`ibkrReads/${C1}/private/snapshot`)).toBeUndefined();
  });

  it('1003 después de un tramo leído: incompleta como cualquier fallo (la cuenta ya existía)', async () => {
    ibkrConH1({ fallar: (n) => (n === 3 ? new IbkrFlexError('ibkrNoDisponible', 1003) : null) });

    const { resultado, lectura } = await leer(DESDE_H1);

    expect(resultado).toMatchObject({ desenlace: 'incompleta', causa: 'ibkrNoDisponible' });
    expect(lectura).toMatchObject({ readUntil: '2023-12-29', error: { causa: 'ibkrNoDisponible', codigoIbkr: 1003 } });
    expect(mockObtenerInforme).toHaveBeenCalledTimes(3);
  });

  it('1003 en todos los tramos: el último cierra la lectura como incompleta sin nada leído', async () => {
    ibkrConH1({ fallar: () => new IbkrFlexError('ibkrNoDisponible', 1003) });

    const { resultado, lectura } = await leer(DESDE_H1);

    expect(resultado).toMatchObject({ desenlace: 'incompleta', causa: 'ibkrNoDisponible' });
    expect(lectura).toMatchObject({ status: 'incompleta', readUntil: null, count: 0, error: { codigoIbkr: 1003 } });
    expect(mockObtenerInforme).toHaveBeenCalledTimes(5);
    expect(doc(`ibkrReads/${C1}/private/snapshot`)).toBeUndefined();
  });

  it('otro fallo pasajero en el primer tramo no se salta: incompleta', async () => {
    ibkrConH1({ fallar: (n) => (n === 1 ? new IbkrFlexError('ibkrNoDisponible', 1001) : null) });

    const { lectura } = await leer(DESDE_H1);

    expect(lectura).toMatchObject({ status: 'incompleta', readUntil: null, error: { codigoIbkr: 1001 } });
    expect(mockObtenerInforme).toHaveBeenCalledTimes(1);
  });
});

describe('token rechazado a mitad — HU 8.2.3 Escenario 6, RN-8.2-H (QA-06)', () => {
  it('1015 en el tramo 1: rechazada, nada guardado y la conexión requiere renovar', async () => {
    ibkrConH1({ fallar: (n) => (n === 1 ? new IbkrFlexError('tokenInvalido', 1015) : null) });

    const { lectura } = await leer(DESDE_H1);

    expect(lectura).toMatchObject({ status: 'fallida', readUntil: null, error: { causa: 'tokenInvalido', codigoIbkr: 1015 } });
    expect(operacionesLeidas()).toHaveLength(0);
    expect(doc(`ibkrConnections/${UID}`).connections[C1].tokenRejectedAt).toBe(AHORA.toISOString());
    expect(mockObtenerInforme).toHaveBeenCalledTimes(1);
  });

  it('1015 en el tramo 3: incompleta hasta el fin del tramo 2, conserva 1 y 2 y la conexión requiere renovar', async () => {
    ibkrConH1({ fallar: (n) => (n === 3 ? new IbkrFlexError('tokenInvalido', 1015) : null) });

    const { lectura } = await leer(DESDE_H1);

    expect(lectura).toMatchObject({ status: 'incompleta', readUntil: '2023-12-29', error: { causa: 'tokenInvalido' } });
    expect(operacionesLeidas()).toHaveLength(hastaElTramo(2));
    expect(doc(`ibkrConnections/${UID}`).connections[C1].tokenRejectedAt).toBe(AHORA.toISOString());
    expect(mockObtenerInforme).toHaveBeenCalledTimes(3);
  });
});

describe('límites de IBKR — HU 8.2.3 Escenario 7, RN-8.2-C (QA-07)', () => {
  it.each([
    ['demasiadasPeticiones', 1018],
    ['demasiadosIntentos', 1025],
  ])('%s (%s) en el tramo 2: incompleta hasta el fin del tramo 1, sin reintentos', async (causa, codigo) => {
    ibkrConH1({ fallar: (n) => (n === 2 ? new IbkrFlexError(causa, codigo) : null) });

    const { lectura } = await leer(DESDE_H1);

    expect(lectura).toMatchObject({ status: 'incompleta', readUntil: '2022-12-30', error: { causa, codigoIbkr: codigo } });
    expect(mockObtenerInforme).toHaveBeenCalledTimes(2);
  });

  it('fila 1: con 3 peticiones por tramo, IBKR nunca recibe 2 en un segundo ni 11 en un minuto con T-A', async () => {
    let reloj = AHORA.getTime();
    jest.spyOn(Date, 'now').mockImplementation(() => reloj);
    const esperar = jest.fn(async (ms) => { reloj += ms; });
    const sellos = [];
    mockObtenerInforme.mockImplementation(async ({ periodo, reservar }) => {
      // SendRequest y dos GetStatement, cada uno con su reserva de cupo.
      for (let i = 0; i < 3; i += 1) {
        if (!(await reservar())) throw new IbkrFlexError('demasiadasPeticiones');
        sellos.push(reloj);
      }
      return informe(enTramo(periodo), { desde: compacta(periodo.desde), hasta: compacta(periodo.hasta), cuentas: ['U1234567', 'U7654321'] });
    });

    const { lectura } = await leer(DESDE_H1, { esperar });

    expect(lectura.status).toBe('terminada');
    expect(sellos).toHaveLength(15);
    sellos.forEach((sello, i) => {
      if (i > 0) expect(sello - sellos[i - 1]).toBeGreaterThanOrEqual(1000);
      expect(sellos.filter((otro) => otro <= sello && sello - otro < 60_000).length).toBeLessThanOrEqual(10);
    });
    expect(esperar).toHaveBeenCalled();
  });
});

describe('consulta agrupada por orden — HU 8.2.3 RN-8.2-H, RN-8.2-D (QA-08)', () => {
  it('en el tramo 1: rechazada, nada guardado, no pide más tramos y la conexión sigue activa', async () => {
    mockObtenerInforme.mockResolvedValue({
      formato: 'xml',
      contenido: '<FlexQueryResponse><FlexStatements><FlexStatement accountId="U1234567" fromDate="20220101" toDate="20221231"><Trades><Order accountId="U1234567" symbol="VOO" quantity="5" levelOfDetail="ORDER" /></Trades></FlexStatement></FlexStatements></FlexQueryResponse>',
    });

    const { lectura } = await leer(DESDE_H1);

    expect(lectura).toMatchObject({ status: 'fallida', error: { causa: 'agrupadaPorOrden' } });
    expect(operacionesLeidas()).toHaveLength(0);
    expect(mockObtenerInforme).toHaveBeenCalledTimes(1);
    expect(doc(`ibkrConnections/${UID}`).connections[C1].tokenRejectedAt).toBeUndefined();
  });
});

describe('desconectar durante una lectura — HU 8.2.3 Escenario 8, RN-8.2.3-B (QA-09)', () => {
  /** Lo que hace `disconnect`: borra la conexión, el secreto y lo leído. */
  async function desconectar() {
    store.docs.set(`ibkrConnections/${UID}`, { userId: UID, connections: {} });
    store.docs.delete(`ibkrSecrets/${C1}`);
    await lecturasRepo.borrarLecturas(C1);
  }

  const nadaDeC1 = () => [...store.docs.keys()].filter((ruta) => ruta.startsWith(`ibkrReads/${C1}`));

  it('al terminar el tramo 2: IBKR no recibe más peticiones y no queda ninguna operación leída', async () => {
    ibkrConH1();

    await leer(DESDE_H1, { antesDelTramo: async (chunkIndex) => { if (chunkIndex === 2) await desconectar(); } });

    expect(mockObtenerInforme).toHaveBeenCalledTimes(2);
    expect(nadaDeC1()).toEqual([]);
  });

  it('mientras IBKR responde el tramo 3: no guarda nada y no queda nada', async () => {
    ibkrConH1({ fallar: () => null });
    const original = mockObtenerInforme.getMockImplementation();
    mockObtenerInforme.mockImplementation(async (args) => {
      const respuesta = await original(args);
      if (args.periodo.desde === TRAMOS_H1[2].desde) await desconectar();
      return respuesta;
    });

    const { resultado } = await leer(DESDE_H1);

    expect(resultado).toEqual({ desenlace: 'descartada' });
    expect(nadaDeC1()).toEqual([]);
  });

  it('mientras se guarda el tramo 3: borra lo recién guardado', async () => {
    ibkrConH1();
    const guardarReal = lecturasRepo.guardarOperaciones;
    jest.spyOn(lecturasRepo, 'guardarOperaciones').mockImplementation(async (connectionId, operaciones, ahora) => {
      const guardadas = await guardarReal(connectionId, operaciones, ahora);
      if (operaciones.some((o) => o.tradeDate >= TRAMOS_H1[2].desde)) {
        store.docs.delete(`ibkrReads/${C1}`);
        store.docs.set(`ibkrConnections/${UID}`, { userId: UID, connections: {} });
      }
      return guardadas;
    });

    const { resultado } = await leer(DESDE_H1);

    expect(resultado).toEqual({ desenlace: 'descartada' });
    expect(nadaDeC1()).toEqual([]);
  });
});

describe('cambios en la conexión durante una lectura — HU 8.2.3 Escenario 9, RN-8.2.3-C (QA-11)', () => {
  it('renovar con T-B al terminar el tramo 2: sigue con T-A y queda completa con 412', async () => {
    mockDescifrarToken.mockImplementation(async (cifrado) => (cifrado === 'cifrado-B' ? T_B : T_A));
    ibkrConH1();

    const { lectura } = await leer(DESDE_H1, {
      antesDelTramo: (chunkIndex) => {
        if (chunkIndex === 2) store.docs.set(`ibkrSecrets/${C1}`, { userId: UID, tokenCiphertext: 'cifrado-B', kmsKey: 'llave' });
      },
    });

    expect(lectura).toMatchObject({ status: 'terminada', count: 412 });
    expect(mockObtenerInforme.mock.calls.map(([args]) => args.token)).toEqual([T_A, T_A, T_A, T_A, T_A]);
    expect(doc(`ibkrSecrets/${C1}`).tokenCiphertext).toBe('cifrado-B');
  });

  it('U7654321 a «no sincronizar» al terminar el tramo 2: los tramos 3 a 5 la siguen incluyendo', async () => {
    ibkrConH1();

    const { lectura } = await leer(DESDE_H1, {
      antesDelTramo: (chunkIndex) => {
        if (chunkIndex !== 2) return;
        const conexiones = doc(`ibkrConnections/${UID}`);
        conexiones.connections[C1].accounts = [
          { accountId: 'U1234567', portfolioAccountId: 'P1' },
          { accountId: 'U7654321', portfolioAccountId: null },
        ];
      },
    });

    expect(lectura).toMatchObject({ status: 'terminada', count: 412 });
    const ultimoTramo = operacionesLeidas().filter((o) => o.tradeDate >= TRAMOS_H1[4].desde);
    expect(ultimoTramo.some((o) => o.accountId === 'U7654321')).toBe(true);
  });

  it('el plan pasa a Free al terminar el tramo 2: incompleta con sinPlan, conserva lo leído y no pide más', async () => {
    ibkrConH1();

    const { lectura } = await leer(DESDE_H1, {
      antesDelTramo: (chunkIndex) => {
        if (chunkIndex === 2) store.docs.set(`userData/${UID}`, { subscription: { planId: 'free', features: { hasBrokerSync: false } } });
      },
    });

    expect(lectura).toMatchObject({ status: 'incompleta', readUntil: '2023-12-29', error: { causa: 'sinPlan' } });
    expect(operacionesLeidas()).toHaveLength(hastaElTramo(2));
    expect(mockObtenerInforme).toHaveBeenCalledTimes(2);
  });
});

describe('el token sigue siendo un secreto en varios tramos — HU 8.2.3 DT-5, RN-8.2-L', () => {
  it('entre tramos, la instantánea solo tiene el token cifrado; al terminar no queda', async () => {
    ibkrConH1();
    let instantanea = null;

    await leer(DESDE_H1, {
      antesDelTramo: (chunkIndex) => {
        if (chunkIndex === 1) instantanea = { ...doc(`ibkrReads/${C1}/private/snapshot`) };
      },
    });

    expect(instantanea).toMatchObject({ tokenCiphertext: 'cifrado', queryId: '900001', assignedAccounts: ['U1234567', 'U7654321'] });
    expect(JSON.stringify(instantanea)).not.toContain(T_A);
    expect(JSON.stringify([...store.docs.values()])).not.toContain(T_A);
    expect(doc(`ibkrReads/${C1}/private/snapshot`)).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------

describe('la bandeja al releer — HU 8.3.1 Escenario 4, RN-8.3-I (QA-05, QA-10)', () => {
  const T6_ID = '4419382730';
  const rutaT6 = `ibkrReads/${C1}/trades/${T6_ID}`;
  const conT6 = (cambios) => R1.map((f) => (f.tradeID === T6_ID ? { ...f, ...cambios } : f));

  /** Descarta T6 como lo haría la bandeja, con su ajuste del contador. */
  function descartarT6() {
    const { documento } = bandeja.descartar(doc(rutaT6), { uid: UID, ahora: AHORA.toISOString(), id: 'd-6' });
    store.docs.set(rutaT6, { ...doc(rutaT6), ...documento });
    const lectura = doc(`ibkrReads/${C1}`);
    store.docs.set(`ibkrReads/${C1}`, {
      ...lectura, pendingByAccount: bandeja.ajustarPendientes(lectura.pendingByAccount, 'U7654321', -1),
    });
  }

  beforeEach(async () => {
    mockObtenerInforme.mockResolvedValue(informe(R1));
    await leer();
  });

  it('la lectura deja las pendientes por cuenta: T4 en U1234567 y T6 en U7654321', () => {
    expect(doc(`ibkrReads/${C1}`).pendingByAccount).toEqual({ U1234567: 1, U7654321: 1 });
    expect(doc(rutaT6)).toMatchObject({ status: 'requiereRevision', decision: null, decisionLog: [], reviewNote: null });
    expect(doc(rutaT6).dataHash).toEqual(expect.any(String));
  });

  it('c) releer con los mismos datos: T6 sigue descartada, con su decisión, y no cuenta como pendiente', async () => {
    descartarT6();

    const { lectura } = await leer();

    expect(doc(rutaT6)).toMatchObject({ status: 'descartada', decision: { id: 'd-6', state: 'vigente' } });
    expect(lectura.pendingByAccount).toEqual({ U1234567: 1 });
    expect(operacionesLeidas()).toHaveLength(7);
  });

  it('a) comisión 1.80 GBP: T6 vuelve a Pendientes con «IBKR cambió esta operación» y cuenta otra vez', async () => {
    descartarT6();
    mockObtenerInforme.mockResolvedValue(informe(conT6({ ibCommission: '-1.80' })));

    const { lectura } = await leer();

    expect(doc(rutaT6)).toMatchObject({
      status: 'requiereRevision', commission: 1.8, decision: null, reviewNote: 'ibkrCambio',
      reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
    });
    expect(doc(rutaT6).decisionLog).toEqual([expect.objectContaining({ id: 'd-6', state: 'deshechaPorIbkr' })]);
    expect(lectura.pendingByAccount).toEqual({ U1234567: 1, U7654321: 1 });
  });

  it('b) comisión 1.70 USD: T6 queda lista, la decisión «reemplazada por IBKR» y nada toca el portafolio (QA-10)', async () => {
    descartarT6();
    const antes = JSON.stringify([doc('portfolioAccounts/P1'), doc('portfolioAccounts/P2')]);
    mockObtenerInforme.mockResolvedValue(informe(conT6({ ibCommissionCurrency: 'USD' })));

    const { lectura } = await leer();

    expect(doc(rutaT6)).toMatchObject({ status: 'lista', reasons: [], decision: { id: 'd-6', state: 'reemplazadaPorIbkr' } });
    expect(lectura.pendingByAccount).toEqual({ U1234567: 1 });
    expect([...store.docs.keys()].some((r) => r.startsWith('transactions/') || r.startsWith('assets/'))).toBe(false);
    expect(JSON.stringify([doc('portfolioAccounts/P1'), doc('portfolioAccounts/P2')])).toBe(antes);
  });

  it('el resumen al completar cuenta la descartada aparte (DT-2)', async () => {
    descartarT6();

    const { lectura } = await leer();

    expect(lectura.summary).toEqual({ total: 7, lista: 4, requiereRevision: 1, noCompatible: 1, descartada: 1, anulada: 0 });
  });
});

// ---------------------------------------------------------------------------
// HU 8.4.1 — Cada operación compatible llega con su activo de Portastock
// @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/qa.md
// ---------------------------------------------------------------------------

describe('el tramo resuelve el activo — HU 8.4.1 (QA-01, QA-02, QA-04, QA-11)', () => {
  /** A1, A3, A4 y una opción del `qa.md` de la 8.4.1, cada una con su `Conid`. */
  const A = [
    { tradeID: '4419383201', accountId: 'U7654321', symbol: 'VUAA', listingExchange: 'LSEETF', conid: '900001001', assetCategory: 'STK', buySell: 'BUY', quantity: '10', tradePrice: '104.88', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261118', tradeTime: '090500' },
    { tradeID: '4419383203', accountId: 'U1234567', symbol: 'MSFT', listingExchange: 'NASDAQ', conid: '900001003', assetCategory: 'STK', buySell: 'SELL', quantity: '-4', tradePrice: '421.05', ibCommission: '-1.00', ibCommissionCurrency: 'USD', tradeDate: '20261103', tradeTime: '140200' },
    { tradeID: '4419383204', accountId: 'U7654321', symbol: 'CSPX', listingExchange: 'LSEETF', conid: '900001004', assetCategory: 'STK', buySell: 'BUY', quantity: '2', tradePrice: '650.10', ibCommission: '-0.50', ibCommissionCurrency: 'USD', tradeDate: '20261122', tradeTime: '100000' },
    { tradeID: '4419383210', accountId: 'U1234567', symbol: 'AAPL 20DEC26 250 C', listingExchange: 'CBOE', conid: '900001010', assetCategory: 'OPT', buySell: 'SELL', quantity: '-1', tradePrice: '3.10', ibCommission: '-0.65', ibCommissionCurrency: 'USD', tradeDate: '20261112', tradeTime: '144700' },
  ];
  /** Existen VUAA.L y MSFT; CSPX no tiene equivalencia. */
  const cotizacionesQa = async (tickers) => new Map(tickers
    .map((t) => t.toUpperCase())
    .filter((t) => ['VUAA.L', 'MSFT'].includes(t))
    .map((t) => [t, { ticker: t, assetType: t === 'MSFT' ? 'stock' : 'etf', currency: 'USD' }]));
  const rutaInstrumento = `userData/${UID}/tickerEquivalences/broker:interactive_brokers#conid::900001001`;

  beforeEach(() => {
    mockTickersQueExisten.mockImplementation(cotizacionesQa);
    mockObtenerInforme.mockResolvedValue(informe(A));
  });

  it('guarda el activo y su origen, deja CSPX en la bandeja y la opción sin activo', async () => {
    const { lectura } = await leer();

    const leidas = porId();
    expect(leidas['4419383201']).toMatchObject({ status: 'lista', reasons: [], asset: { ticker: 'VUAA.L', origin: 'memoria' } });
    expect(leidas['4419383203']).toMatchObject({ status: 'lista', asset: { ticker: 'MSFT', origin: 'automatico', assetType: 'stock' } });
    expect(leidas['4419383204']).toMatchObject({
      status: 'requiereRevision', asset: null,
      reasons: [{ code: 'activoSinEquivalencia', symbol: 'CSPX', listingExchange: 'LSEETF' }],
    });
    expect(leidas['4419383210']).toMatchObject({ status: 'noCompatible', asset: null, reasons: [{ code: 'tipoDeActivo', assetClass: 'OPT' }] });
    expect(lectura.pendingByAccount).toEqual({ U7654321: 1 });
    expect(lectura.summary).toMatchObject({ total: 4, lista: 2, requiereRevision: 1, noCompatible: 1 });
  });

  it('QA-01: aprende 900001001 → VUAA.L por instrumento; QA-09: releer no lo duplica ni duplica A1', async () => {
    await leer();
    expect(doc(rutaInstrumento)).toMatchObject({ kind: 'instrument', resolvedSymbol: 'VUAA.L', sourceSymbol: 'VUAA' });

    await leer();

    const instrumentos = [...store.docs.keys()].filter((r) => r.includes('#conid::'));
    expect(instrumentos).toEqual([rutaInstrumento]);
    expect(porId()['4419383201'].asset).toMatchObject({ ticker: 'VUAA.L', via: 'instrumento' });
    expect(operacionesLeidas()).toHaveLength(4);
  });

  it('QA-11: nada toca transacciones, activos ni saldos', async () => {
    const antes = JSON.stringify([doc('portfolioAccounts/P1'), doc('portfolioAccounts/P2')]);

    await leer();

    expect([...store.docs.keys()].some((r) => r.startsWith('transactions/') || r.startsWith('assets/'))).toBe(false);
    expect(JSON.stringify([doc('portfolioAccounts/P1'), doc('portfolioAccounts/P2')])).toBe(antes);
  });

  it('DT-4: sin servicio de cotizaciones la lectura termina incompleta, sin guardar ni aprender nada', async () => {
    const { CotizacionesNoDisponibles } = jest.requireActual('../ibkrTickerCheck');
    mockTickersQueExisten.mockRejectedValue(new CotizacionesNoDisponibles('HTTP 503'));

    const { resultado, lectura } = await leer();

    expect(resultado).toEqual({ desenlace: 'incompleta', causa: 'cotizacionesNoDisponibles' });
    expect(lectura).toMatchObject({ status: 'incompleta', error: { causa: 'cotizacionesNoDisponibles' } });
    expect(operacionesLeidas()).toHaveLength(0);
    expect(doc(rutaInstrumento)).toBeUndefined();
  });
});
