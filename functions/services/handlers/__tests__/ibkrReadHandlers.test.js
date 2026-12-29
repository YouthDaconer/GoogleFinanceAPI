/**
 * HU 8.2.1 — Poner en cola una lectura, ver lo leído y el ciclo de vida de lo
 * leído al renovar, editar y desconectar.
 *
 * Firestore en memoria (el de `services/__tests__/support`); el plan se
 * simula. `startRead` nunca habla con IBKR: eso lo hace el worker
 * (`ibkrReadService.test.js`).
 *
 * HU 8.2.2 — El estado de cada operación, el resumen por estado y los
 * filtros de la vista.
 *
 * @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/qa.md
 * @see platform-docs/stories/8.2.2-operaciones-no-utilizables-ibkr/qa.md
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

const mockObtenerInforme = jest.fn();
jest.mock('../../ibkr/ibkrFlexClient', () => {
  const real = jest.requireActual('../../ibkr/ibkrFlexClient');
  return { ...real, obtenerInforme: (...args) => mockObtenerInforme(...args) };
});

const { HttpsError } = require('firebase-functions/v2/https');
const { store } = require('../../__tests__/support/firestoreEnMemoria');
const { startRead, listReadTrades, updateAssignments, saveConnection, disconnect } = require('../ibkrHandlers');
const { guardarOperaciones } = require('../../ibkr/ibkrReadsRepository');
const { clasificarOperacion } = require('../../ibkr/ibkrTradeClassification');
const { hoyEnZona } = require('../../ibkr/ibkrConnectionRules');
const { DateTime } = require('luxon');

const UID = 'u-pro';
const C1 = 'c1';
const T_A = '100000000000000000006666';
const ctx = (uid = UID) => ({ auth: { uid } });
const doc = (ruta) => store.docs.get(ruta);

/** Una fecha relativa a hoy en Nueva York, como cuenta el servidor. */
const diasAtras = (dias) => DateTime.fromISO(hoyEnZona()).minus({ days: dias }).toISODate();

function sembrar({ accounts, expiresOn, extra = {}, uid = UID } = {}) {
  store.docs.set('portfolioAccounts/P1', { userId: uid, name: 'Broker USD', isActive: true });
  store.docs.set('portfolioAccounts/P2', { userId: uid, name: 'Broker EUR', isActive: true });
  store.docs.set(`ibkrConnections/${uid}`, {
    userId: uid,
    connections: {
      [C1]: {
        queryId: '900001',
        tokenLast4: '6666',
        expiresOn: expiresOn || DateTime.fromISO(hoyEnZona()).plus({ years: 1 }).toISODate(),
        accounts: accounts || [
          { accountId: 'U1234567', portfolioAccountId: 'P1' },
          { accountId: 'U7654321', portfolioAccountId: 'P2' },
        ],
        createdAt: '2026-11-01T00:00:00.000Z',
        ...extra,
      },
    },
  });
  store.docs.set(`ibkrSecrets/${C1}`, { userId: uid, tokenCiphertext: 'cifrado', kmsKey: 'llave' });
}

/** Una operación leída en el formato único. */
const operacion = (tradeId, accountId, tradeDate, tradeTime = '10:00:00') => ({
  tradeId, orderId: `o${tradeId}`, executionId: `e${tradeId}`, accountId, symbol: 'VOO', conid: '1', isin: 'US0',
  listingExchange: 'ARCA', assetClass: 'STK', tradeDate, tradeTime, side: 'compra', quantity: 1, price: 512.4371,
  currency: 'USD', commission: 1, commissionCurrency: 'USD', originalTradeId: null,
});

/** Las 7 operaciones de R-1 (T6 es de U7654321). */
const R1 = [
  operacion('4419382701', 'U1234567', '2026-11-24', '10:31:05'),
  operacion('4419382702', 'U1234567', '2026-11-24', '10:31:06'),
  operacion('4419382711', 'U1234567', '2026-11-03', '14:02:00'),
  operacion('4419382712', 'U1234567', '2026-11-10', '11:02:00'),
  operacion('4419382720', 'U1234567', '2026-11-12', '14:47:00'),
  operacion('4419382730', 'U7654321', '2026-11-18', '09:05:00'),
  operacion('4419382740', 'U1234567', '2026-11-20', '19:58:00'),
];

async function leerR1() {
  await guardarOperaciones(C1, R1, '2026-11-27T16:00:00.000Z');
  store.docs.set(`ibkrReads/${C1}`, {
    userId: UID, connectionId: C1, readId: 'r0', status: 'terminada', from: '2026-08-29',
    requestedAt: '2026-11-27T15:59:00.000Z', lastSuccess: { at: '2026-11-27T16:00:00.000Z', from: '2026-08-29', to: '2026-11-26', count: 7 },
    accountsInQuery: ['U1234567', 'U7654321'], error: null,
  });
}

async function rechazo(promesa) {
  try {
    await promesa;
  } catch (error) {
    return error;
  }
  throw new Error('se esperaba un rechazo');
}

beforeEach(() => {
  store.docs.clear();
  Object.keys(mockPlanes).forEach((uid) => delete mockPlanes[uid]);
  mockObtenerInforme.mockReset();
  sembrar();
  jest.spyOn(console, 'log').mockImplementation(() => {});
  jest.spyOn(console, 'warn').mockImplementation(() => {});
});

afterEach(() => jest.restoreAllMocks());

// ---------------------------------------------------------------------------

describe('startRead — HU 8.2.1 Escenario 1', () => {
  it('pone la lectura en cola y responde al instante, sin hablar con IBKR', async () => {
    const desde = diasAtras(90);

    const { readId } = await startRead(ctx(), { connectionId: C1, from: desde });

    expect(readId).toEqual(expect.any(String));
    expect(doc(`ibkrReads/${C1}`)).toMatchObject({
      userId: UID, connectionId: C1, readId, status: 'enCola', from: desde, error: null, lastSuccess: null,
    });
    expect(mockObtenerInforme).not.toHaveBeenCalled();
  });

  it('una lectura nueva conserva la última que terminó bien (RN-8.2.1-D)', async () => {
    await leerR1();

    await startRead(ctx(), { connectionId: C1, from: diasAtras(90) });

    expect(doc(`ibkrReads/${C1}`).lastSuccess).toMatchObject({ from: '2026-08-29', count: 7 });
    expect(doc(`ibkrReads/${C1}`).accountsInQuery).toEqual(['U1234567', 'U7654321']);
  });

  it('HU 8.2.3: deja la lectura con su periodo hasta ayer y su progreso en cero', async () => {
    const desde = diasAtras(90);

    await startRead(ctx(), { connectionId: C1, from: desde });

    const reglas = require('../../ibkr/ibkrConnectionRules');
    const to = reglas.ultimoDiaPublicado(reglas.hoyEnZona());
    const lectura = doc(`ibkrReads/${C1}`);
    expect(lectura).toMatchObject({ from: desde, to, chunkIndex: 0, chunkCount: 1, readUntil: null, count: 0 });
    expect(lectura.heartbeatAt).toBe(lectura.requestedAt);
  });

  it('HU 8.2.3: desde el mínimo de cuatro años son 5 tramos', async () => {
    const reglas = require('../../ibkr/ibkrConnectionRules');
    const hoy = reglas.hoyEnZona();
    const { min } = reglas.rangoDeLectura(hoy);

    await startRead(ctx(), { connectionId: C1, from: min });

    expect(doc(`ibkrReads/${C1}`).chunkCount).toBe(reglas.tramosDeLectura(min, reglas.ultimoDiaPublicado(hoy)).length);
    expect(doc(`ibkrReads/${C1}`).chunkCount).toBeGreaterThanOrEqual(4);
  });

  it('la respuesta no lleva el token', async () => {
    const respuesta = await startRead(ctx(), { connectionId: C1, from: diasAtras(90) });

    expect(JSON.stringify(respuesta)).not.toContain(T_A);
  });
});

describe('startRead — fecha «desde» (HU 8.2.3 Escenario 2, RN-8.2-B, QA-02)', () => {
  const minimo = () => {
    const reglas = require('../../ibkr/ibkrConnectionRules');
    return reglas.rangoDeLectura(reglas.hoyEnZona()).min;
  };
  /** El 31 de diciembre anterior al mínimo. */
  const antesDelMinimo = () => `${Number(minimo().slice(0, 4)) - 1}-12-31`;

  it.each([[367], [90], [0]])('hoy − %i días se acepta (más de un año ya no se rechaza)', async (dias) => {
    await expect(startRead(ctx(), { connectionId: C1, from: diasAtras(dias) })).resolves.toHaveProperty('readId');
  });

  it('el 1 de enero de cuatro años antes se acepta', async () => {
    await expect(startRead(ctx(), { connectionId: C1, from: minimo() })).resolves.toHaveProperty('readId');
  });

  it.each([
    ['el 31 de diciembre anterior al mínimo', antesDelMinimo],
    ['pasado mañana', () => diasAtras(-2)],
    ['vacía', () => ''],
    ['sin formato', () => '27/11/2026'],
  ])('%s se rechaza sin poner nada en cola', async (_caso, fecha) => {
    const error = await rechazo(startRead(ctx(), { connectionId: C1, from: fecha() }));

    expect(error).toBeInstanceOf(HttpsError);
    expect(error.code).toBe('invalid-argument');
    expect(error.details).toEqual({ causa: 'fechaDesdeInvalida' });
    expect(doc(`ibkrReads/${C1}`)).toBeUndefined();
  });
});

describe('startRead — una lectura a la vez (HU 8.2.3 Escenario 4, RN-8.2-C, DT-3, QA-04)', () => {
  const pedidaHace = (ms, status = 'leyendo', heartbeatHace = null) => {
    store.docs.set(`ibkrReads/${C1}`, {
      userId: UID, connectionId: C1, readId: 'r-colgada', status, from: diasAtras(90),
      requestedAt: new Date(Date.now() - ms).toISOString(),
      heartbeatAt: heartbeatHace === null ? null : new Date(Date.now() - heartbeatHace).toISOString(),
    });
  };

  it('QA-09: una segunda lectura (otra pestaña o petición directa) se rechaza', async () => {
    await startRead(ctx(), { connectionId: C1, from: diasAtras(90) });

    const error = await rechazo(startRead(ctx(), { connectionId: C1, from: diasAtras(90) }));

    expect(error.code).toBe('failed-precondition');
    expect(error.details).toEqual({ causa: 'lecturaEnCurso' });
  });

  it('una lectura colgada hace 5 minutos todavía bloquea', async () => {
    pedidaHace(5 * 60_000);

    const error = await rechazo(startRead(ctx(), { connectionId: C1, from: diasAtras(90) }));

    expect(error.details).toEqual({ causa: 'lecturaEnCurso' });
  });

  it('una lectura pedida hace 20 minutos que avanzó hace 1 minuto (va por el tramo 4) bloquea', async () => {
    pedidaHace(20 * 60_000, 'enCola', 60_000);

    const error = await rechazo(startRead(ctx(), { connectionId: C1, from: diasAtras(90) }));

    expect(error.details).toEqual({ causa: 'lecturaEnCurso' });
  });

  it('a los 6 minutos sin avanzar se puede volver a leer', async () => {
    pedidaHace(20 * 60_000, 'leyendo', 6 * 60_000);

    const { readId } = await startRead(ctx(), { connectionId: C1, from: diasAtras(90) });

    expect(doc(`ibkrReads/${C1}`)).toMatchObject({ readId, status: 'enCola' });
  });

  it.each([['terminada'], ['incompleta'], ['fallida']])('tras una lectura %s se puede leer de nuevo', async (status) => {
    pedidaHace(5_000, status);

    await expect(startRead(ctx(), { connectionId: C1, from: diasAtras(90) })).resolves.toHaveProperty('readId');
  });
});

describe('solo una conexión utilizable — Escenario 8 (QA-11)', () => {
  it.each([
    ['por vencer', { expiresOn: DateTime.fromISO(hoyEnZona()).plus({ days: 8 }).toISODate() }, true],
    ['requiere renovar por vencimiento', { expiresOn: diasAtras(1) }, false],
    ['requiere renovar por token rechazado', { extra: { tokenRejectedAt: '2026-11-27T10:00:00.000Z' } }, false],
    ['sin cuentas asignadas', { accounts: [{ accountId: 'U1234567', portfolioAccountId: null }] }, false],
  ])('%s → leer y ver permitidos: %s', async (_caso, opciones, permitido) => {
    store.docs.clear();
    sembrar(opciones);

    const lectura = startRead(ctx(), { connectionId: C1, from: diasAtras(90) });
    const ver = listReadTrades(ctx(), { connectionId: C1 });

    if (permitido) {
      await expect(lectura).resolves.toHaveProperty('readId');
      await expect(ver).resolves.toHaveProperty('trades');
    } else {
      for (const promesa of [lectura, ver]) {
        const error = await rechazo(promesa);
        expect(error.code).toBe('failed-precondition');
        expect(error.details.causa).toBe('conexionNoUtilizable');
      }
      expect(doc(`ibkrReads/${C1}`)).toBeUndefined();
    }
  });

  it('en pausa por plan: leer y ver se rechazan por plan', async () => {
    mockPlanes[UID] = 'free';

    for (const promesa of [
      startRead(ctx(), { connectionId: C1, from: diasAtras(90) }),
      listReadTrades(ctx(), { connectionId: C1 }),
    ]) {
      const error = await rechazo(promesa);
      expect(error.code).toBe('permission-denied');
    }
    expect(doc(`ibkrReads/${C1}`)).toBeUndefined();
  });
});

describe('solo lo mío — Escenario 9 (QA-12)', () => {
  beforeEach(leerR1);

  it('U-OTRO no puede leer ni ver la conexión C1 de U-PRO', async () => {
    store.docs.set('ibkrConnections/u-otro', { userId: 'u-otro', connections: {} });

    for (const promesa of [
      startRead(ctx('u-otro'), { connectionId: C1, from: diasAtras(90) }),
      listReadTrades(ctx('u-otro'), { connectionId: C1 }),
    ]) {
      const error = await rechazo(promesa);
      expect(error.code).toBe('not-found');
    }
    expect(doc(`ibkrReads/${C1}`).readId).toBe('r0');
  });

  it('U-NOAUT, fuera de la lista de publicación, se rechaza (RN-8.1-K)', async () => {
    store.docs.set('featureRollouts/brokerSync', { allowedUids: ['u-otro'] });

    const error = await rechazo(startRead(ctx(), { connectionId: C1, from: diasAtras(90) }));

    expect(error.code).toBe('permission-denied');
    expect(error.details).toEqual({ causa: 'noAutorizado' });
  });
});

describe('listReadTrades — la vista (Escenarios 1 y 12, QA-01, QA-15)', () => {
  it('sin lecturas: ninguna operación', async () => {
    await expect(listReadTrades(ctx(), { connectionId: C1 })).resolves.toEqual({
      trades: [],
      nextCursor: null,
      total: 0,
      summary: { total: 0, lista: 0, requiereRevision: 0, noCompatible: 0, descartada: 0, anulada: 0 },
    });
  });

  it('QA-01: las 7, las más recientes primero (T1 y T2 arriba, T3 al final), con su cuenta de portafolio', async () => {
    await leerR1();

    const { trades, total, nextCursor } = await listReadTrades(ctx(), { connectionId: C1 });

    expect(total).toBe(7);
    expect(nextCursor).toBeNull();
    expect(trades.map((t) => t.tradeId)).toEqual([
      '4419382702', '4419382701', '4419382740', '4419382730', '4419382720', '4419382712', '4419382711',
    ]);
    expect(trades.find((t) => t.tradeId === '4419382730').portfolioAccountId).toBe('P2');
    expect(trades[0]).not.toHaveProperty('sortKey');
    expect(trades[0]).not.toHaveProperty('lastReadAt');
  });

  it('QA-15: con 120 operaciones se cargan por partes de 50, sin repetir ninguna', async () => {
    const muchas = Array.from({ length: 120 }, (_, i) => operacion(`${5000 + i}`, 'U1234567', '2026-11-20', `10:${String(i % 60).padStart(2, '0')}:00`));
    await guardarOperaciones(C1, muchas, '2026-11-27T16:00:00.000Z');

    const primera = await listReadTrades(ctx(), { connectionId: C1 });
    const segunda = await listReadTrades(ctx(), { connectionId: C1, cursor: primera.nextCursor });
    const tercera = await listReadTrades(ctx(), { connectionId: C1, cursor: segunda.nextCursor });

    expect([primera.trades.length, segunda.trades.length, tercera.trades.length]).toEqual([50, 50, 20]);
    expect(primera.total).toBe(120);
    expect(segunda.total).toBeUndefined();
    expect(tercera.nextCursor).toBeNull();
    const ids = [...primera.trades, ...segunda.trades, ...tercera.trades].map((t) => t.tradeId);
    expect(new Set(ids).size).toBe(120);
  });

  it.each([[{ cursor: 5 }], [{ cursor: 'x'.repeat(101) }], [{ pageSize: 0 }], [{ pageSize: 101 }], [{ pageSize: 2.5 }]])(
    'rechaza una página mal pedida %j',
    async (extra) => {
      const error = await rechazo(listReadTrades(ctx(), { connectionId: C1, ...extra }));

      expect(error.code).toBe('invalid-argument');
    },
  );
});

describe('qué se ve — RN-8.2-A (QA-03)', () => {
  beforeEach(leerR1);

  it('fila 2: con U7654321 en «no sincronizar», T6 deja de mostrarse', async () => {
    await updateAssignments(ctx(), {
      connectionId: C1,
      assignments: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: null }],
    });

    const { trades, total } = await listReadTrades(ctx(), { connectionId: C1 });

    expect(total).toBe(6);
    expect(trades.map((t) => t.tradeId)).not.toContain('4419382730');
  });

  it('fila 3: al volver a asignarla, T6 reaparece sin leer de nuevo', async () => {
    await updateAssignments(ctx(), {
      connectionId: C1,
      assignments: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: null }],
    });
    await updateAssignments(ctx(), {
      connectionId: C1,
      assignments: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: 'P2' }],
    });

    const { total } = await listReadTrades(ctx(), { connectionId: C1 });

    expect(total).toBe(7);
  });
});

describe('ciclo de vida de lo leído — Escenario 10, RN-8.2-K (QA-14)', () => {
  beforeEach(leerR1);

  it('renovar el token conserva lo leído y limpia el rechazo del token', async () => {
    const conexiones = doc(`ibkrConnections/${UID}`);
    conexiones.connections[C1].tokenRejectedAt = '2026-11-27T10:00:00.000Z';
    store.docs.set(`ibkrConnections/${UID}`, conexiones);
    store.docs.set('ibkrValidations/v-renovar', {
      userId: UID, connectionId: C1, queryId: '900001', expiresOn: '2027-11-27', tokenCiphertext: 'cifrado-b', kmsKey: 'llave',
      tokenLast4: '7777', accounts: ['U1234567', 'U7654321'], openPositionsIncluded: true, createdAt: new Date().toISOString(),
    });

    await saveConnection(ctx(), { validationId: 'v-renovar' });

    expect(doc(`ibkrConnections/${UID}`).connections[C1].tokenRejectedAt).toBeUndefined();
    expect((await listReadTrades(ctx(), { connectionId: C1 })).total).toBe(7);
  });

  it('editar asignaciones sin cambios conserva las 7', async () => {
    await updateAssignments(ctx(), {
      connectionId: C1,
      assignments: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: 'P2' }],
    });

    expect((await listReadTrades(ctx(), { connectionId: C1 })).total).toBe(7);
  });

  it('desconectar borra la lectura y sus operaciones, y nada más', async () => {
    store.docs.set('transactions/tx1', { userId: UID, accountId: 'P1', amount: 3 });

    await disconnect(ctx(), { connectionId: C1 });

    expect([...store.docs.keys()].filter((ruta) => ruta.startsWith('ibkrReads/'))).toEqual([]);
    expect(doc('transactions/tx1')).toEqual({ userId: UID, accountId: 'P1', amount: 3 });
    expect(doc('portfolioAccounts/P1')).toBeDefined();
  });

  it('desconectar otra vez termina de borrar lo leído que quedó de un intento anterior', async () => {
    store.docs.set(`ibkrConnections/${UID}`, { userId: UID, connections: {} });

    await disconnect(ctx(), { connectionId: C1 });

    expect(doc(`ibkrReads/${C1}`)).toBeUndefined();
  });

  it('otro usuario que pide desconectar C1 no borra lo leído de U-PRO', async () => {
    store.docs.set('ibkrConnections/u-otro', { userId: 'u-otro', connections: {} });

    await disconnect(ctx('u-otro'), { connectionId: C1 });

    expect(doc(`ibkrReads/${C1}`)).toBeDefined();
    expect((await listReadTrades(ctx(), { connectionId: C1 })).total).toBe(7);
  });
});

describe('editar asignaciones con cuentas nuevas — RN-8.2.1-E (QA-16)', () => {
  beforeEach(() => {
    const conexiones = doc(`ibkrConnections/${UID}`);
    conexiones.connections[C1].newAccounts = ['U5550002'];
    store.docs.set(`ibkrConnections/${UID}`, conexiones);
  });

  it('paso 3: U5550002 se puede marcar «no sincronizar» y el aviso desaparece', async () => {
    await updateAssignments(ctx(), {
      connectionId: C1,
      assignments: [
        { accountId: 'U1234567', portfolioAccountId: 'P1' },
        { accountId: 'U7654321', portfolioAccountId: 'P2' },
        { accountId: 'U5550002', portfolioAccountId: null },
      ],
    });

    const conexion = doc(`ibkrConnections/${UID}`).connections[C1];
    expect(conexion.newAccounts).toEqual([]);
    expect(conexion.accounts).toContainEqual({ accountId: 'U5550002', portfolioAccountId: null });
  });

  it('una cuenta que no vino en la consulta ni en la última lectura se sigue rechazando', async () => {
    const error = await rechazo(updateAssignments(ctx(), {
      connectionId: C1,
      assignments: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U9999999', portfolioAccountId: null }],
    }));

    expect(error.code).toBe('invalid-argument');
  });
});

// ---------------------------------------------------------------------------
// HU 8.2.2 — Estado, resumen y filtros
// ---------------------------------------------------------------------------

/** La lectura base de la 8.2.2: R-1 con T4 anulación, T5 opción y T6 con comisión en GBP. */
const R1_CLASIFICABLE = R1.map((o) => {
  if (o.tradeId === '4419382712') return { ...o, symbol: 'MSFT', originalTradeId: '4419382711' };
  if (o.tradeId === '4419382720') return { ...o, symbol: 'AAPL 20DEC26 250 C', assetClass: 'OPT' };
  if (o.tradeId === '4419382730') return { ...o, symbol: 'VUAA', commissionCurrency: 'GBP' };
  return o;
});

/** Guarda la lectura base como lo hace el worker: con su estado (RN-8.2.2-B). */
async function leerBase822({ conEstado = true } = {}) {
  const operaciones = conEstado
    ? R1_CLASIFICABLE.map((o) => ({ ...o, ...clasificarOperacion(o) }))
    : R1_CLASIFICABLE;
  await guardarOperaciones(C1, operaciones, '2026-11-27T16:00:00.000Z');
  store.docs.set(`ibkrReads/${C1}`, {
    userId: UID, connectionId: C1, readId: 'r0', status: 'terminada', from: '2026-08-29',
    requestedAt: '2026-11-27T15:59:00.000Z', lastSuccess: { at: '2026-11-27T16:00:00.000Z', from: '2026-08-29', to: '2026-11-26', count: 7 },
    accountsInQuery: ['U1234567', 'U7654321'], error: null,
  });
}

const ids = (trades) => trades.map((t) => t.tradeId).sort();

describe('listReadTrades — cada operación con su estado (HU 8.2.2 Escenario 1, QA-01)', () => {
  beforeEach(() => leerBase822());

  it('resumen «Total 7 · Listas 4 · Requieren revisión 2 · No compatibles 1»', async () => {
    const { summary, total } = await listReadTrades(ctx(), { connectionId: C1 });

    expect(summary).toEqual({ total: 7, lista: 4, requiereRevision: 2, noCompatible: 1, descartada: 0, anulada: 0 });
    expect(total).toBe(7);
  });

  it('cada fila trae el estado y el motivo de la tabla de datos base', async () => {
    const { trades } = await listReadTrades(ctx(), { connectionId: C1 });
    const porId = Object.fromEntries(trades.map((t) => [t.tradeId, t]));

    expect(porId['4419382712']).toMatchObject({ status: 'requiereRevision', reasons: [{ code: 'anula', tradeId: '4419382711' }] });
    expect(porId['4419382720']).toMatchObject({ status: 'noCompatible', reasons: [{ code: 'tipoDeActivo', assetClass: 'OPT' }] });
    expect(porId['4419382730']).toMatchObject({
      status: 'requiereRevision', reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
    });
    ['4419382701', '4419382702', '4419382711', '4419382740'].forEach((tradeId) => {
      expect(porId[tradeId]).toMatchObject({ status: 'lista', reasons: [] });
    });
  });

  it('las páginas siguientes no traen el resumen', async () => {
    const primera = await listReadTrades(ctx(), { connectionId: C1, pageSize: 3 });
    const segunda = await listReadTrades(ctx(), { connectionId: C1, pageSize: 3, cursor: primera.nextCursor });

    expect(primera.summary).toBeDefined();
    expect(segunda.summary).toBeUndefined();
  });
});

describe('listReadTrades — filtros por estado y cuenta (HU 8.2.2 Escenario 4, QA-04)', () => {
  beforeEach(() => leerBase822());

  const RESUMEN_BASE = { total: 7, lista: 4, requiereRevision: 2, noCompatible: 1, descartada: 0, anulada: 0 };

  it.each([
    ['Todos · Todas', {}, ['4419382701', '4419382702', '4419382711', '4419382712', '4419382720', '4419382730', '4419382740']],
    ['Requiere revisión · Todas', { status: 'requiereRevision' }, ['4419382712', '4419382730']],
    ['Todos · U•••4321', { accountId: 'U7654321' }, ['4419382730']],
    ['Lista · U•••4567', { status: 'lista', accountId: 'U1234567' }, ['4419382701', '4419382702', '4419382711', '4419382740']],
    ['No compatible · U•••4321', { status: 'noCompatible', accountId: 'U7654321' }, []],
  ])('%s: las filas de la tabla y el resumen sin cambio', async (_caso, filtros, esperadas) => {
    const { trades, summary } = await listReadTrades(ctx(), { connectionId: C1, ...filtros });

    expect(ids(trades)).toEqual(esperadas);
    expect(summary).toEqual(RESUMEN_BASE);
  });

  it('los filtros se mantienen al pedir la página siguiente', async () => {
    const primera = await listReadTrades(ctx(), { connectionId: C1, status: 'lista', pageSize: 2 });
    const segunda = await listReadTrades(ctx(), { connectionId: C1, status: 'lista', pageSize: 2, cursor: primera.nextCursor });

    expect([...primera.trades, ...segunda.trades].every((t) => t.status === 'lista')).toBe(true);
    expect(primera.trades.length + segunda.trades.length).toBe(4);
    expect(segunda.nextCursor).toBeNull();
  });

  it.each([
    [{ status: 'pendiente' }],
    [{ status: 3 }],
    [{ accountId: '' }],
    [{ accountId: 7654321 }],
    [{ accountId: 'U'.repeat(21) }],
  ])('rechaza un filtro inválido %j con filtroInvalido', async (filtros) => {
    const error = await rechazo(listReadTrades(ctx(), { connectionId: C1, ...filtros }));

    expect(error.code).toBe('invalid-argument');
    expect(error.details).toEqual({ causa: 'filtroInvalido' });
  });

  it('filtros en null equivalen a no filtrar', async () => {
    const { trades } = await listReadTrades(ctx(), { connectionId: C1, status: null, accountId: null });

    expect(trades).toHaveLength(7);
  });
});

describe('listReadTrades — el resumen solo cuenta las cuentas asignadas (HU 8.2.2 RN-8.2.2-C, QA-05)', () => {
  beforeEach(async () => {
    await leerBase822();
    await updateAssignments(ctx(), {
      connectionId: C1,
      assignments: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: null }],
    });
  });

  it('con U7654321 en «no sincronizar»: «Total 6 · Listas 4 · Requieren revisión 1 · No compatibles 1»', async () => {
    const { summary } = await listReadTrades(ctx(), { connectionId: C1 });

    expect(summary).toEqual({ total: 6, lista: 4, requiereRevision: 1, noCompatible: 1, descartada: 0, anulada: 0 });
  });

  it('pedir la cuenta que ya no está asignada da una lista vacía, sin mostrar T6', async () => {
    const { trades, summary } = await listReadTrades(ctx(), { connectionId: C1, accountId: 'U7654321' });

    expect(trades).toEqual([]);
    expect(summary.total).toBe(6);
  });
});

describe('listReadTrades — operaciones leídas antes de la HU 8.2.2 (DT-1)', () => {
  beforeEach(() => leerBase822({ conEstado: false }));

  it('cada fila sale clasificada al vuelo', async () => {
    const { trades } = await listReadTrades(ctx(), { connectionId: C1 });

    expect(trades.find((t) => t.tradeId === '4419382720')).toMatchObject({ status: 'noCompatible' });
    expect(trades.find((t) => t.tradeId === '4419382730')).toMatchObject({ status: 'requiereRevision' });
  });

  it('el filtro por estado usa la clasificación al vuelo', async () => {
    const { trades } = await listReadTrades(ctx(), { connectionId: C1, status: 'requiereRevision' });

    expect(ids(trades)).toEqual(['4419382712', '4419382730']);
  });

  it('el resumen las cuenta como «lista» hasta releer', async () => {
    const { summary } = await listReadTrades(ctx(), { connectionId: C1 });

    expect(summary).toEqual({ total: 7, lista: 7, requiereRevision: 0, noCompatible: 0, descartada: 0, anulada: 0 });
  });
});

// ---------------------------------------------------------------------------
// HU 8.4.1 — La vista trae el activo de Portastock de cada operación (QA-10)
// @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/qa.md
// ---------------------------------------------------------------------------

describe('listReadTrades — el activo en Portastock (HU 8.4.1, QA-10)', () => {
  const VUAA_L = { ticker: 'VUAA.L', origin: 'memoria', via: 'simbolo', assetType: 'etf', currency: 'USD' };
  const conActivo = (base, asset) => ({ ...base, asset, ...clasificarOperacion({ ...base, asset }) });

  beforeEach(async () => {
    await leerR1();
    await guardarOperaciones(C1, [
      conActivo({ ...operacion('4419383201', 'U7654321', '2026-11-18'), symbol: 'VUAA', listingExchange: 'LSEETF' }, VUAA_L),
      conActivo({ ...operacion('4419383204', 'U7654321', '2026-11-22'), symbol: 'CSPX', listingExchange: 'LSEETF' }, null),
    ], '2026-12-01T07:00:00.000Z');
  });

  it('cada fila trae su activo y origen; la que no tiene equivalencia, su motivo', async () => {
    const { trades } = await listReadTrades(ctx(), { connectionId: C1, accountId: 'U7654321' });
    const porId = Object.fromEntries(trades.map((t) => [t.tradeId, t]));

    expect(porId['4419383201']).toMatchObject({ status: 'lista', asset: VUAA_L });
    expect(porId['4419383204']).toMatchObject({
      status: 'requiereRevision', asset: null,
      reasons: [{ code: 'activoSinEquivalencia', symbol: 'CSPX', listingExchange: 'LSEETF' }],
    });
    // Las leídas antes de la HU no traen `asset` (DT-1).
    expect(porId['4419382730']).not.toHaveProperty('asset');
  });

  it('U-OTRO no ve el activo de las operaciones de U-PRO', async () => {
    store.docs.set('ibkrConnections/u-otro', { userId: 'u-otro', connections: {} });

    const error = await rechazo(listReadTrades(ctx('u-otro'), { connectionId: C1 }));

    expect(error.code).toBe('not-found');
  });
});
