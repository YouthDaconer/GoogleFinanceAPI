/**
 * HU 8.3.1 — Las acciones de la Bandeja de operaciones: ver, descartar y
 * deshacer, con sus permisos y sin tocar el portafolio.
 *
 * Firestore en memoria (el de `services/__tests__/support`); el plan se
 * simula. Datos de `qa.md`: U-PRO con P1, P2 y P3; C1 (••••6666, U1234567 → P1
 * y U7654321 → P2) con la lectura base T1 a T7 más T9; C2 (••••7777,
 * U5550001 → P3) con T20.
 *
 * HU 8.3.2 — `indicateCommission`, su validación, deshacer y la relectura por
 * el mismo camino que el worker (`guardarOperaciones`).
 *
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/qa.md
 * @see platform-docs/stories/8.3.2-indicar-comision-divisa/qa.md
 */

jest.mock('../../firebaseAdmin', () => ({
  firestore: () => require('../../__tests__/support/firestoreEnMemoria').db,
}));

const mockPlanes = {};
jest.mock('../../helpers/subscriptionValidator', () => ({
  validateFeatureAccess: jest.fn(async (uid) => {
    if (mockPlanes[uid] === 'free') {
      // eslint-disable-next-line global-require
      const { HttpsError } = require('firebase-functions/v2/https');
      throw new HttpsError('permission-denied', 'Esta funcionalidad requiere un plan Pro activo.');
    }
  }),
}));

const { DateTime } = require('luxon');
const { store } = require('../../__tests__/support/firestoreEnMemoria');
const {
  listInbox, discardTrade, undoDecision, indicateCommission,
} = require('../ibkrInboxHandlers');
const { disconnect } = require('../ibkrHandlers');
const lecturasRepo = require('../../ibkr/ibkrReadsRepository');
const { clasificarOperacion } = require('../../ibkr/ibkrTradeClassification');
const { hoyEnZona } = require('../../ibkr/ibkrConnectionRules');

const UID = 'u-pro';
const C1 = 'c1';
const C2 = 'c2';
const T4 = '4419382712';
const T6 = '4419382730';
const T9 = '4419382901';
const T20 = '4419383001';
const ctx = (uid = UID) => ({ auth: { uid } });
const doc = (ruta) => store.docs.get(ruta);
const enUnAno = () => DateTime.fromISO(hoyEnZona()).plus({ years: 1 }).toISODate();

/** Una operación leída en el formato único, clasificada como la guarda el worker. */
const operacion = (overrides) => {
  const base = {
    orderId: null, executionId: null, symbol: 'VOO', conid: '1', isin: 'US0', listingExchange: 'ARCA',
    assetClass: 'STK', tradeTime: '10:00:00', side: 'compra', quantity: 1, price: 512.44, currency: 'USD',
    commission: 1, commissionCurrency: 'USD', originalTradeId: null,
    ...overrides,
  };
  return { ...base, ...clasificarOperacion(base) };
};

/** Lectura base de C1 (qa.md). */
const LECTURA_C1 = [
  operacion({ tradeId: '4419382701', accountId: 'U1234567', tradeDate: '2026-11-24' }),
  operacion({ tradeId: '4419382702', accountId: 'U1234567', tradeDate: '2026-11-24' }),
  operacion({ tradeId: '4419382711', accountId: 'U1234567', tradeDate: '2026-11-03', symbol: 'MSFT', side: 'venta', quantity: 4, price: 421.05 }),
  operacion({ tradeId: T4, accountId: 'U1234567', tradeDate: '2026-11-10', symbol: 'MSFT', quantity: 4, price: 421.05, originalTradeId: '4419382711' }),
  operacion({ tradeId: '4419382720', accountId: 'U1234567', tradeDate: '2026-11-12', symbol: 'AAPL 20DEC26 250 C', assetClass: 'OPT' }),
  operacion({ tradeId: T6, accountId: 'U7654321', tradeDate: '2026-11-18', symbol: 'VUAA', listingExchange: 'LSEETF', quantity: 10, price: 104.88, commission: 1.7, commissionCurrency: 'GBP' }),
  operacion({ tradeId: '4419382740', accountId: 'U1234567', tradeDate: '2026-11-20', symbol: 'NVDA' }),
  operacion({ tradeId: T9, accountId: 'U1234567', tradeDate: '2026-11-21', symbol: 'AAPL', side: 'venta', quantity: 2, price: 228.1, commission: 0.9, commissionCurrency: 'EUR', originalTradeId: '4419382900' }),
];
const LECTURA_C2 = [
  operacion({ tradeId: T20, accountId: 'U5550001', tradeDate: '2026-11-25', price: 515, commission: 0.8, commissionCurrency: 'CAD' }),
];

const conexion = (tokenLast4, accounts, extra = {}) => ({
  queryId: '900001', tokenLast4, expiresOn: enUnAno(), accounts, createdAt: `2026-11-0${tokenLast4 === '6666' ? 1 : 2}T00:00:00.000Z`, ...extra,
});

/** Guarda una lectura terminada, como la deja el worker, con sus pendientes. */
async function leerConexion(uid, connectionId, operaciones) {
  await lecturasRepo.guardarOperaciones(connectionId, operaciones, '2026-11-27T16:00:00.000Z');
  store.docs.set(`ibkrReads/${connectionId}`, {
    userId: uid, connectionId, readId: `r-${connectionId}`, status: 'terminada', from: '2026-08-29',
    pendingByAccount: await lecturasRepo.pendientesPorCuenta(connectionId),
  });
}

async function sembrar({ conC2 = false, c1 = {} } = {}) {
  ['P1', 'P2', 'P3'].forEach((id) => store.docs.set(`portfolioAccounts/${id}`, { userId: UID, name: id, isActive: true }));
  const connections = {
    [C1]: conexion('6666', [
      { accountId: 'U1234567', portfolioAccountId: 'P1' },
      { accountId: 'U7654321', portfolioAccountId: 'P2' },
    ], c1),
  };
  if (conC2) connections[C2] = conexion('7777', [{ accountId: 'U5550001', portfolioAccountId: 'P3' }]);
  store.docs.set(`ibkrConnections/${UID}`, { userId: UID, connections });
  store.docs.set(`ibkrSecrets/${C1}`, { userId: UID, tokenCiphertext: 'cifrado', kmsKey: 'llave' });
  await leerConexion(UID, C1, LECTURA_C1);
  if (conC2) {
    store.docs.set(`ibkrSecrets/${C2}`, { userId: UID, tokenCiphertext: 'cifrado', kmsKey: 'llave' });
    await leerConexion(UID, C2, LECTURA_C2);
  }
}

const ids = (filas) => filas.map((fila) => fila.trade.tradeId);
const pendientesDe = (connectionId = C1) => doc(`ibkrReads/${connectionId}`).pendingByAccount;

async function rechazo(promesa) {
  try {
    await promesa;
  } catch (error) {
    return error;
  }
  throw new Error('se esperaba un rechazo');
}

/** Cambia las asignaciones de C1 en el documento del usuario. */
function asignarC1(accounts) {
  const conexiones = doc(`ibkrConnections/${UID}`);
  store.docs.set(`ibkrConnections/${UID}`, {
    ...conexiones, connections: { ...conexiones.connections, [C1]: { ...conexiones.connections[C1], accounts } },
  });
}

beforeEach(async () => {
  store.docs.clear();
  Object.keys(mockPlanes).forEach((uid) => delete mockPlanes[uid]);
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(console, 'warn').mockImplementation(() => {});
  await sembrar();
});

afterEach(() => jest.restoreAllMocks());

// ---------------------------------------------------------------------------

describe('listInbox — Escenario 1, RN-8.3-A y RN-8.3-B (QA-01)', () => {
  it('Pendientes tiene T9, T6 y T4, las más recientes primero; no salen las listas ni la no compatible', async () => {
    const { pending, resolved } = await listInbox(ctx());

    expect(ids(pending)).toEqual([T9, T6, T4]);
    expect(resolved).toEqual([]);
  });

  it('cada fila trae su origen, la cuenta de IBKR, su cuenta de portafolio y todos sus motivos', async () => {
    const { pending } = await listInbox(ctx());
    const [t9, t6, t4] = pending;

    expect(t4).toMatchObject({
      origin: { channel: 'ibkr', connectionId: C1, tokenLast4: '6666' },
      accountId: 'U1234567', portfolioAccountId: 'P1',
      trade: { tradeDate: '2026-11-10', symbol: 'MSFT', side: 'compra', quantity: 4, price: 421.05, currency: 'USD', commission: 1, commissionCurrency: 'USD' },
      reasons: [{ code: 'anula', tradeId: '4419382711' }],
    });
    expect(t6).toMatchObject({ accountId: 'U7654321', portfolioAccountId: 'P2', reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }] });
    expect(t9.reasons).toEqual([{ code: 'anula', tradeId: '4419382900' }, { code: 'comisionEnOtraDivisa', currency: 'EUR' }]);
  });

  it('nunca devuelve el token ni la traza de decisiones', async () => {
    const respuesta = JSON.stringify(await listInbox(ctx()));

    expect(respuesta).not.toContain('cifrado');
    expect(respuesta).not.toContain('decisionLog');
    expect(respuesta).not.toContain('dataHash');
  });

  it('con C2 suma T20, con su propio origen (QA-07)', async () => {
    store.docs.clear();
    await sembrar({ conC2: true });

    const { pending } = await listInbox(ctx());

    expect(ids(pending)).toEqual([T9, T6, T4, T20]);
    expect(pending[3].origin).toEqual({ channel: 'ibkr', connectionId: C2, tokenLast4: '7777' });
    expect(pendientesDe(C1)).toEqual({ U1234567: 2, U7654321: 1 });
    expect(pendientesDe(C2)).toEqual({ U5550001: 1 });
  });
});

describe('discardTrade — Escenario 2, RN-8.3-F (QA-02)', () => {
  it('T6 queda descartada con quién y cuándo, pasa a Resueltas y el contador baja en uno', async () => {
    const { discarded, decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });

    expect(discarded).toBe(true);
    expect(doc(`ibkrReads/${C1}/trades/${T6}`)).toMatchObject({
      status: 'descartada',
      reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
      decision: { id: decisionId, action: 'descartar', state: 'vigente', decidedBy: UID, decidedAt: expect.any(String) },
    });
    expect(pendientesDe()).toEqual({ U1234567: 2 });

    const { pending, resolved } = await listInbox(ctx());
    expect(ids(pending)).toEqual([T9, T4]);
    expect(ids(resolved)).toEqual([T6]);
    expect(resolved[0].decision).toMatchObject({ id: decisionId, action: 'descartar', state: 'vigente' });
  });

  it('descartar otra vez lo ya descartado no tiene efecto (DT-6)', async () => {
    await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });

    const segunda = await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });

    expect(segunda).toEqual({ discarded: false, decisionId: null });
    expect(pendientesDe()).toEqual({ U1234567: 2 });
  });

  it('una operación lista no se descarta: no es una fila de la bandeja', async () => {
    expect(await discardTrade(ctx(), { connectionId: C1, tradeId: '4419382701' })).toEqual({ discarded: false, decisionId: null });
    expect(doc(`ibkrReads/${C1}/trades/4419382701`).status).toBe('lista');
  });

  it('sin operación, o con un id inválido o inexistente, se rechaza', async () => {
    expect((await rechazo(discardTrade(ctx(), { connectionId: C1 }))).code).toBe('invalid-argument');
    expect((await rechazo(discardTrade(ctx(), { connectionId: C1, tradeId: 'a/b' }))).code).toBe('invalid-argument');
    expect((await rechazo(discardTrade(ctx(), { connectionId: C1, tradeId: '999' }))).code).toBe('not-found');
  });
});

describe('undoDecision — Escenario 3, RN-8.3-G (QA-03, QA-04)', () => {
  it('deshacer el descarte de T9 la devuelve a Pendientes con sus dos motivos y el contador sube', async () => {
    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T9 });
    expect(pendientesDe()).toEqual({ U1234567: 1, U7654321: 1 });

    const { undone } = await undoDecision(ctx(), { connectionId: C1, tradeId: T9, decisionId });

    expect(undone).toBe(true);
    const { pending, resolved } = await listInbox(ctx());
    expect(ids(pending)).toEqual([T9, T6, T4]);
    expect(pending[0].reasons).toHaveLength(2);
    expect(resolved).toEqual([]);
    expect(pendientesDe()).toEqual({ U1234567: 2, U7654321: 1 });
  });

  it('deshacer dos veces sobre la misma decisión: la segunda no cambia nada y el contador no se duplica (QA-04)', async () => {
    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });
    await undoDecision(ctx(), { connectionId: C1, tradeId: T6, decisionId });

    const segunda = await undoDecision(ctx(), { connectionId: C1, tradeId: T6, decisionId });

    expect(segunda).toEqual({ undone: false });
    expect(pendientesDe()).toEqual({ U1234567: 2, U7654321: 1 });
    expect(ids((await listInbox(ctx())).pending).filter((id) => id === T6)).toHaveLength(1);
  });

  it('sin decisión, se rechaza la entrada', async () => {
    expect((await rechazo(undoDecision(ctx(), { connectionId: C1, tradeId: T6 }))).code).toBe('invalid-argument');
  });
});

describe('conexión que no se puede usar — Escenario 7, RN-8.3-K (QA-08)', () => {
  it('«requiere renovar»: las filas se ven, pero el servidor rechaza descartar y deshacer', async () => {
    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });
    store.docs.clear();
    await sembrar({ c1: { tokenRejectedAt: '2026-11-29T07:00:00.000Z' } });
    store.docs.set(`ibkrReads/${C1}/trades/${T6}`, {
      ...doc(`ibkrReads/${C1}/trades/${T6}`), status: 'descartada', decision: { id: decisionId, state: 'vigente', action: 'descartar' },
    });

    const { pending, resolved } = await listInbox(ctx());
    const descartar = await rechazo(discardTrade(ctx(), { connectionId: C1, tradeId: T4 }));
    const deshacer = await rechazo(undoDecision(ctx(), { connectionId: C1, tradeId: T6, decisionId }));

    expect(ids(pending)).toEqual([T9, T4]);
    expect(ids(resolved)).toEqual([T6]);
    expect(descartar.code).toBe('failed-precondition');
    expect(descartar.details).toMatchObject({ causa: 'conexionNoUtilizable', estado: 'requiereRenovar' });
    expect(deshacer.code).toBe('failed-precondition');
    expect(doc(`ibkrReads/${C1}/trades/${T4}`).status).toBe('requiereRevision');
  });

  it('«en pausa por plan» (pasó a Free): ve sus filas (DT-5), pero no puede descartar', async () => {
    mockPlanes[UID] = 'free';

    const { pending } = await listInbox(ctx());
    const error = await rechazo(discardTrade(ctx(), { connectionId: C1, tradeId: T4 }));

    expect(ids(pending)).toEqual([T9, T6, T4]);
    expect(error.code).toBe('permission-denied');
    expect(doc(`ibkrReads/${C1}/trades/${T4}`).status).toBe('requiereRevision');
  });

  it('«por vencer»: descartar y deshacer funcionan', async () => {
    store.docs.clear();
    await sembrar({ c1: { expiresOn: DateTime.fromISO(hoyEnZona()).plus({ days: 5 }).toISODate() } });

    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T4 });
    const { undone } = await undoDecision(ctx(), { connectionId: C1, tradeId: T4, decisionId });

    expect(decisionId).toEqual(expect.any(String));
    expect(undone).toBe(true);
  });
});

describe('solo lo mío — Escenario 8, RN-8.3-K (QA-09)', () => {
  it('U-OTRO no ve las filas de U-PRO ni puede descartarlas ni deshacerlas', async () => {
    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });

    expect(await listInbox(ctx('u-otro'))).toEqual({ pending: [], resolved: [] });
    expect((await rechazo(discardTrade(ctx('u-otro'), { connectionId: C1, tradeId: T4 }))).code).toBe('not-found');
    expect((await rechazo(undoDecision(ctx('u-otro'), { connectionId: C1, tradeId: T6, decisionId }))).code).toBe('not-found');
    expect(doc(`ibkrReads/${C1}/trades/${T4}`).status).toBe('requiereRevision');
    expect(doc(`ibkrReads/${C1}/trades/${T6}`).status).toBe('descartada');
  });

  it('U-FREE sin conexiones: la bandeja vacía (DT-5); descartar, rechazado por plan', async () => {
    mockPlanes['u-free'] = 'free';

    expect(await listInbox(ctx('u-free'))).toEqual({ pending: [], resolved: [] });
    expect((await rechazo(discardTrade(ctx('u-free'), { connectionId: C1, tradeId: T4 }))).code).toBe('permission-denied');
  });

  it('U-NOAUT, fuera de la lista de autorizados: ni consulta ni descarta', async () => {
    store.docs.set('featureRollouts/brokerSync', { allowedUids: [UID] });

    const consultar = await rechazo(listInbox(ctx('u-noaut')));
    const descartar = await rechazo(discardTrade(ctx('u-noaut'), { connectionId: C1, tradeId: T4 }));

    expect(consultar.code).toBe('permission-denied');
    expect(consultar.details).toEqual({ causa: 'noAutorizado' });
    expect(descartar.details).toEqual({ causa: 'noAutorizado' });
  });

  it('U-LIFE descarta y deshace una fila de su propia conexión', async () => {
    store.docs.clear();
    store.docs.set('portfolioAccounts/L1', { userId: 'u-life', name: 'Vida', isActive: true });
    store.docs.set('ibkrConnections/u-life', {
      userId: 'u-life', connections: { cl: conexion('5555', [{ accountId: 'U9990001', portfolioAccountId: 'L1' }]) },
    });
    await leerConexion('u-life', 'cl', [operacion({ tradeId: '777', accountId: 'U9990001', tradeDate: '2026-11-20', commissionCurrency: 'EUR' })]);

    const { decisionId } = await discardTrade(ctx('u-life'), { connectionId: 'cl', tradeId: '777' });
    const { undone } = await undoDecision(ctx('u-life'), { connectionId: 'cl', tradeId: '777', decisionId });

    expect(undone).toBe(true);
    expect(doc('ibkrReads/cl').pendingByAccount).toEqual({ U9990001: 1 });
  });
});

describe('nada toca el portafolio — Escenario 9, RN-8.3-H (QA-10)', () => {
  it('descartar T4, T6 y T9 y deshacer T6 no crean ni cambian transacciones, activos ni cuentas', async () => {
    const antes = JSON.stringify(['P1', 'P2', 'P3'].map((id) => doc(`portfolioAccounts/${id}`)));

    await discardTrade(ctx(), { connectionId: C1, tradeId: T4 });
    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });
    await discardTrade(ctx(), { connectionId: C1, tradeId: T9 });
    await undoDecision(ctx(), { connectionId: C1, tradeId: T6, decisionId });

    expect([...store.docs.keys()].some((r) => r.startsWith('transactions/') || r.startsWith('assets/'))).toBe(false);
    expect(JSON.stringify(['P1', 'P2', 'P3'].map((id) => doc(`portfolioAccounts/${id}`)))).toBe(antes);
  });
});

describe('desconectar borra la bandeja de esa conexión — Escenario 10, RN-8.3-L (QA-11)', () => {
  it('desconectar C1 borra sus filas y decisiones; T20 de C2 sigue', async () => {
    store.docs.clear();
    await sembrar({ conC2: true });
    await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });

    await disconnect(ctx(), { connectionId: C1 });

    const { pending, resolved } = await listInbox(ctx());
    expect(ids(pending)).toEqual([T20]);
    expect(resolved).toEqual([]);
    expect(doc(`ibkrReads/${C1}`)).toBeUndefined();
    expect([...store.docs.keys()].some((r) => r.startsWith(`ibkrReads/${C1}/`))).toBe(false);
  });
});

describe('dejo de sincronizar una cuenta — Escenario 11, RN-8.3-A (QA-13)', () => {
  it('a) T6 pendiente: con U7654321 «no sincronizar» no sale; al reasignarla, vuelve con su motivo', async () => {
    asignarC1([{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: null }]);
    expect(ids((await listInbox(ctx())).pending)).toEqual([T9, T4]);

    asignarC1([{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: 'P2' }]);
    const { pending } = await listInbox(ctx());
    expect(ids(pending)).toEqual([T9, T6, T4]);
    expect(pending[1].reasons).toEqual([{ code: 'comisionEnOtraDivisa', currency: 'GBP' }]);
  });

  it('b) T6 descartada: se oculta de Resueltas y vuelve con «Descartada» y su decisión', async () => {
    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T6 });

    asignarC1([{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: null }]);
    expect((await listInbox(ctx())).resolved).toEqual([]);

    asignarC1([{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: 'P2' }]);
    const { resolved } = await listInbox(ctx());
    expect(ids(resolved)).toEqual([T6]);
    expect(resolved[0]).toMatchObject({ status: 'descartada', decision: { id: decisionId, state: 'vigente' } });
  });

  it('una cuenta sin asignar no se puede resolver aunque se pida directamente', async () => {
    asignarC1([{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: null }]);

    const error = await rechazo(discardTrade(ctx(), { connectionId: C1, tradeId: T6 }));

    expect(error.code).toBe('failed-precondition');
    expect(error.details).toEqual({ causa: 'cuentaNoAsignada' });
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// HU 8.3.2 — Indicar la comisión en la divisa de la operación
// ─────────────────────────────────────────────────────────────────────────────

const indicar = (amount, tradeId = T6, uid = UID) => indicateCommission(ctx(uid), { connectionId: C1, tradeId, amount });
const T6_LEIDA = () => LECTURA_C1.find((op) => op.tradeId === T6);

describe('indicateCommission — Escenario 1, RN-8.3-D (QA-01)', () => {
  it('T6 con 2.15 USD queda lista, pasa a Resueltas con la comisión y el contador baja a 2', async () => {
    const respuesta = await indicar(2.15);

    expect(respuesta).toEqual({
      indicated: true,
      decisionId: expect.any(String),
      pending: false,
      reasons: [],
      indicatedCommission: { amount: 2.15, currency: 'USD' },
    });
    expect(doc(`ibkrReads/${C1}/trades/${T6}`)).toMatchObject({
      status: 'lista', commission: 1.7, commissionCurrency: 'GBP',
      indicatedCommission: { amount: 2.15, currency: 'USD', indicatedBy: UID },
    });
    expect(pendientesDe()).toEqual({ U1234567: 2 });

    const { pending, resolved } = await listInbox(ctx());
    expect(ids(pending)).toEqual([T9, T4]);
    expect(ids(resolved)).toEqual([T6]);
    expect(resolved[0]).toMatchObject({
      decision: { id: respuesta.decisionId, action: 'indicarComision', state: 'vigente' },
      indicatedCommission: { amount: 2.15, currency: 'USD' },
      trade: { commission: 1.7, commissionCurrency: 'GBP' },
    });
  });

  it('repetir sobre la ya resuelta no tiene efecto ni cuenta dos veces (DT-6)', async () => {
    await indicar(2.15);

    expect(await indicar(2.15)).toEqual({
      indicated: false, decisionId: null, pending: false, reasons: [], indicatedCommission: null,
    });
    expect(pendientesDe()).toEqual({ U1234567: 2 });
  });

  it('T4 (solo anula) no admite indicar comisión: no cambia nada', async () => {
    expect((await indicar(1, T4)).indicated).toBe(false);
    expect(doc(`ibkrReads/${C1}/trades/${T4}`).indicatedCommission).toBeNull();
  });
});

describe('indicateCommission — monto inválido, Escenario 2, DT-5 (QA-02)', () => {
  it.each([
    ['vacío', undefined],
    ['texto', 'dos'],
    ['-1', -1],
    ['-0.01', -0.01],
    ['infinito', Infinity],
    ['NaN', NaN],
    ['número como texto', '2.15'],
  ])('%s se rechaza con montoInvalido y no cambia nada', async (_nombre, amount) => {
    const error = await rechazo(indicar(amount));

    expect(error.code).toBe('invalid-argument');
    expect(error.details).toEqual({ causa: 'montoInvalido' });
    expect(doc(`ibkrReads/${C1}/trades/${T6}`).status).toBe('requiereRevision');
    expect(pendientesDe()).toEqual({ U1234567: 2, U7654321: 1 });
  });

  it('0 y 0.01 se aceptan', async () => {
    expect((await indicar(0)).indicatedCommission).toEqual({ amount: 0, currency: 'USD' });
    store.docs.clear();
    await sembrar();
    expect((await indicar(0.01)).indicatedCommission).toEqual({ amount: 0.01, currency: 'USD' });
  });
});

describe('deshacer la comisión indicada — Escenario 3 (QA-03)', () => {
  it('T6 vuelve a Pendientes con «comisión en GBP», sin la indicada; volver a indicar funciona', async () => {
    const { decisionId } = await indicar(2.15);

    const { undone } = await undoDecision(ctx(), { connectionId: C1, tradeId: T6, decisionId });

    expect(undone).toBe(true);
    const { pending, resolved } = await listInbox(ctx());
    const t6 = pending.find((fila) => fila.trade.tradeId === T6);
    expect(t6.reasons).toEqual([{ code: 'comisionEnOtraDivisa', currency: 'GBP' }]);
    expect(t6.indicatedCommission).toBeNull();
    expect(resolved).toEqual([]);
    expect(pendientesDe()).toEqual({ U1234567: 2, U7654321: 1 });
    expect((await undoDecision(ctx(), { connectionId: C1, tradeId: T6, decisionId })).undone).toBe(false);
    expect((await indicar(2.2)).indicated).toBe(true);
  });
});

describe('IBKR vuelve a traer la operación — Escenario 4, RN-8.3-I, DT-4 (QA-04)', () => {
  const releer = async (cambios) => {
    const base = T6_LEIDA();
    const datos = { ...base, ...cambios };
    await lecturasRepo.guardarOperaciones(C1, [{ ...datos, ...clasificarOperacion(datos) }], '2026-12-01T07:02:00.000Z');
    return doc(`ibkrReads/${C1}/trades/${T6}`);
  };

  it('a) 1.80 GBP: vuelve a Pendientes con «IBKR cambió» y sin la comisión indicada', async () => {
    await indicar(2.15);

    const releida = await releer({ commission: 1.8 });

    expect(releida).toMatchObject({ status: 'requiereRevision', reviewNote: 'ibkrCambio', indicatedCommission: null, decision: null });
    expect(await lecturasRepo.pendientesPorCuenta(C1)).toEqual({ U1234567: 2, U7654321: 1 });
  });

  it('b) 2.20 USD: queda lista con la de IBKR y la decisión «reemplazada por IBKR»', async () => {
    await indicar(2.15);

    const releida = await releer({ commission: 2.2, commissionCurrency: 'USD' });

    expect(releida).toMatchObject({ status: 'lista', commission: 2.2, indicatedCommission: null });
    expect(releida.decision.state).toBe('reemplazadaPorIbkr');
  });

  it('c) los mismos datos: sigue lista con 2.15 USD indicada', async () => {
    await indicar(2.15);

    const releida = await releer({});

    expect(releida).toMatchObject({ status: 'lista', reasons: [], indicatedCommission: { amount: 2.15 } });
    expect(releida.decision.state).toBe('vigente');
    expect(await lecturasRepo.pendientesPorCuenta(C1)).toEqual({ U1234567: 2 });
  });
});

describe('dos motivos — Escenario 5, RN-8.3.2-A (QA-05)', () => {
  it('T9 con 0.98: sigue pendiente por «anula»; Cambiar a 9.80; descartar y deshacer conservan 9.80', async () => {
    const primera = await indicar(0.98, T9);

    expect(primera).toEqual({
      indicated: true, decisionId: null, pending: true,
      reasons: [{ code: 'anula', tradeId: '4419382900' }],
      indicatedCommission: { amount: 0.98, currency: 'USD' },
    });
    expect(pendientesDe()).toEqual({ U1234567: 2, U7654321: 1 });

    expect((await indicar(9.8, T9)).indicatedCommission.amount).toBe(9.8);
    const { decisionId } = await discardTrade(ctx(), { connectionId: C1, tradeId: T9 });
    await undoDecision(ctx(), { connectionId: C1, tradeId: T9, decisionId });

    const t9 = (await listInbox(ctx())).pending.find((fila) => fila.trade.tradeId === T9);
    expect(t9.reasons).toEqual([{ code: 'anula', tradeId: '4419382900' }]);
    expect(t9.indicatedCommission).toEqual({ amount: 9.8, currency: 'USD' });
    expect(pendientesDe()).toEqual({ U1234567: 2, U7654321: 1 });
  });
});

describe('permisos — Escenario 6, RN-8.3-K (QA-06)', () => {
  it('«requiere renovar»: se rechaza y la fila no cambia', async () => {
    store.docs.clear();
    await sembrar({ c1: { tokenRejectedAt: '2026-11-29T07:00:00.000Z' } });

    const error = await rechazo(indicar(2.15));

    expect(error.code).toBe('failed-precondition');
    expect(error.details).toMatchObject({ causa: 'conexionNoUtilizable', estado: 'requiereRenovar' });
    expect(doc(`ibkrReads/${C1}/trades/${T6}`).status).toBe('requiereRevision');
  });

  it('pasó a Free: rechazado por plan', async () => {
    mockPlanes[UID] = 'free';

    expect((await rechazo(indicar(2.15))).code).toBe('permission-denied');
  });

  it('U-OTRO no puede indicar en la conexión de U-PRO; U-NOAUT tampoco', async () => {
    expect((await rechazo(indicar(2.15, T6, 'u-otro'))).code).toBe('not-found');
    store.docs.set('featureRollouts/brokerSync', { allowedUids: [UID] });
    expect((await rechazo(indicar(2.15, T6, 'u-noaut'))).details).toEqual({ causa: 'noAutorizado' });
    expect(doc(`ibkrReads/${C1}/trades/${T6}`).indicatedCommission).toBeNull();
  });

  it('«por vencer»: indicar funciona', async () => {
    store.docs.clear();
    await sembrar({ c1: { expiresOn: DateTime.fromISO(hoyEnZona()).plus({ days: 5 }).toISODate() } });

    expect((await indicar(2.15)).indicated).toBe(true);
  });

  it('nada toca transacciones, activos ni cuentas de portafolio (RN-8.3-H)', async () => {
    const antes = JSON.stringify(['P1', 'P2', 'P3'].map((id) => doc(`portfolioAccounts/${id}`)));

    await indicar(2.15);
    await indicar(0.98, T9);

    expect([...store.docs.keys()].some((r) => r.startsWith('transactions/') || r.startsWith('assets/'))).toBe(false);
    expect(JSON.stringify(['P1', 'P2', 'P3'].map((id) => doc(`portfolioAccounts/${id}`)))).toBe(antes);
  });
});
