/**
 * HU 8.2.1 — Una lectura de operaciones de IBKR, de principio a fin.
 *
 * Firestore en memoria (el de `services/__tests__/support`); IBKR y Cloud KMS
 * simulados. Datos de `qa.md`: U-PRO con P1 y P2, conexión C1 (U1234567 → P1,
 * U7654321 → P2) e informe R-1 (T1 a T7).
 *
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/qa.md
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

const { store } = require('../../__tests__/support/firestoreEnMemoria');
const { IbkrFlexError } = require('../ibkrFlexClient');
const { ejecutarLectura } = require('../ibkrReadService');
const { esLanzamiento, FUNCTION_CONFIG } = require('../ibkrReadWorker');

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
}

let contador = 0;
/** Deja una lectura en cola, como `startRead`, y la corre. */
async function leer(desde = '2026-08-29') {
  contador += 1;
  const readId = `r${contador}`;
  const anterior = doc(`ibkrReads/${C1}`) || {};
  store.docs.set(`ibkrReads/${C1}`, {
    lastSuccess: null, accountsInQuery: [], ...anterior,
    userId: UID, connectionId: C1, readId, status: 'enCola', from: desde, requestedAt: AHORA.toISOString(), error: null,
  });
  const resultado = await ejecutarLectura({ userId: UID, connectionId: C1, readId, from: desde }, { ahora: () => AHORA });
  return { resultado, lectura: doc(`ibkrReads/${C1}`) };
}

beforeEach(() => {
  sembrar();
  mockObtenerInforme.mockReset();
  mockDescifrarToken.mockReset();
  mockDescifrarToken.mockResolvedValue(T_A);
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

describe('IBKR falla — HU 8.2.1 Escenario 4 y RN-8.2.1-C (QA-06)', () => {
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

    expect(resultado).toEqual({ desenlace: 'fallida', causa });
    expect(JSON.stringify(operacionesLeidas())).toBe(antes);
    expect(lectura).toMatchObject({ status: 'fallida', error: { causa, codigoIbkr: codigo } });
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

    const resultado = await ejecutarLectura({ userId: UID, connectionId: C1, readId: 'vieja', from: '2026-08-29' }, { ahora: () => AHORA });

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

describe('ibkrReadWorker — HU 8.2.1 DT-1', () => {
  it('escucha ibkrReads/{connectionId}, sin reintentos y con el token de servicio para el relevo', () => {
    expect(FUNCTION_CONFIG).toMatchObject({ document: 'ibkrReads/{connectionId}', retry: false, minInstances: 0 });
    expect(FUNCTION_CONFIG.secrets).toHaveLength(1);
  });

  it.each([
    ['una lectura nueva en cola', null, { status: 'enCola', readId: 'r1' }, true],
    ['otra lectura en cola tras una terminada', { status: 'terminada', readId: 'r1' }, { status: 'enCola', readId: 'r2' }, true],
    ['el propio paso a leyendo', { status: 'enCola', readId: 'r1' }, { status: 'leyendo', readId: 'r1' }, false],
    ['el cierre de la lectura', { status: 'leyendo', readId: 'r1' }, { status: 'terminada', readId: 'r1' }, false],
    ['el borrado al desconectar', { status: 'terminada', readId: 'r1' }, null, false],
  ])('%s → %s', (_caso, antes, despues, esperado) => {
    expect(esLanzamiento(antes, despues)).toBe(esperado);
  });
});
