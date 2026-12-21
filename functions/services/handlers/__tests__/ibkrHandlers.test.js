/**
 * HU 8.1 — Conectar, renovar, reasignar y desconectar una cuenta de IBKR.
 *
 * Firestore es un doble en memoria: lo que interesa es qué queda guardado
 * después de cada acción, y que el historial (transactions, assets) no se toca.
 * IBKR y Cloud KMS se simulan.
 *
 * Usuarios y datos de `qa.md`: U-PRO con P1, P2, P3; tokens T-A (…6666) y
 * T-B (…7777); cuentas de IBKR U1234567, U7654321, U5550001.
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/qa.md
 */

const { HttpsError } = require('firebase-functions/v2/https');

// ---------------------------------------------------------------------------
// Firestore en memoria
// ---------------------------------------------------------------------------

const almacen = new Map();
let contadorIds = 0;
const clave = (coleccion, id) => `${coleccion}/${id}`;
const copiar = (valor) => (valor === undefined ? undefined : JSON.parse(JSON.stringify(valor)));

function referencia(coleccion, id) {
  return {
    id,
    path: clave(coleccion, id),
    get: async () => instantanea(coleccion, id),
    set: async (datos) => { almacen.set(clave(coleccion, id), copiar(datos)); },
    delete: async () => { almacen.delete(clave(coleccion, id)); },
  };
}

function instantanea(coleccion, id) {
  const datos = almacen.get(clave(coleccion, id));
  return { id, exists: datos !== undefined, data: () => copiar(datos), ref: referencia(coleccion, id) };
}

const firestoreFalso = {
  collection: (coleccion) => ({
    doc: (id) => {
      contadorIds += 1;
      return referencia(coleccion, id || `auto${contadorIds}`);
    },
    where: (campo, operador, valor) => ({
      get: async () => {
        const docs = [...almacen.keys()]
          .filter((k) => k.startsWith(`${coleccion}/`))
          .map((k) => instantanea(coleccion, k.slice(coleccion.length + 1)))
          .filter((doc) => doc.data()[campo] === valor);
        return { docs, empty: docs.length === 0 };
      },
    }),
  }),
  runTransaction: async (fn) => {
    const escrituras = [];
    const resultado = await fn({
      get: async (ref) => ref.get(),
      set: (ref, datos) => escrituras.push(() => ref.set(datos)),
      delete: (ref) => escrituras.push(() => ref.delete()),
    });
    for (const escribir of escrituras) await escribir();
    return resultado;
  },
  batch: () => {
    const borrados = [];
    return { delete: (ref) => borrados.push(ref), commit: async () => { for (const ref of borrados) await ref.delete(); } };
  },
  // HU 8.2.1: desconectar borra la lectura de la conexión y sus operaciones.
  recursiveDelete: async (ref) => { almacen.delete(ref.path); },
};

jest.mock('../../firebaseAdmin', () => ({ firestore: () => firestoreFalso }));

// ---------------------------------------------------------------------------
// Plan, IBKR y KMS
// ---------------------------------------------------------------------------

const planes = {};
jest.mock('../../helpers/subscriptionValidator', () => ({
  validateFeatureAccess: jest.fn(async (uid, feature) => {
    if (feature !== 'hasBrokerSync' || planes[uid] === 'free') {
      // eslint-disable-next-line global-require
      const { HttpsError: Error403 } = require('firebase-functions/v2/https');
      throw new Error403('permission-denied', 'Esta funcionalidad requiere un plan Pro activo.');
    }
  }),
}));

const mockObtenerInforme = jest.fn();
jest.mock('../../ibkr/ibkrFlexClient', () => {
  const real = jest.requireActual('../../ibkr/ibkrFlexClient');
  return { ...real, obtenerInforme: (...args) => mockObtenerInforme(...args) };
});

const mockCifrarToken = jest.fn();
jest.mock('../../ibkr/ibkrTokenVault', () => ({ cifrarToken: (...args) => mockCifrarToken(...args) }));

const { IbkrFlexError } = require('../../ibkr/ibkrFlexClient');
const { validateConnection, saveConnection, updateAssignments, disconnect } = require('../ibkrHandlers');
const { VALID_ACTIONS, RATE_LIMIT_KEYS } = require('../../unified/ibkrOperations');
const { RATE_LIMITS } = require('../../../config/rateLimits');

// ---------------------------------------------------------------------------
// Datos de qa.md
// ---------------------------------------------------------------------------

const T_A = '100000000000000000006666';
const T_B = '200000000000000000007777';
const ctx = (uid = 'u-pro') => ({ auth: { uid } });

/** Informe Flex con las cuentas dadas y Trades completa. */
const informeCon = (cuentas, { openPositions = true } = {}) => {
  const estados = cuentas.map((cuenta) => `<FlexStatement accountId="${cuenta}"><Trades><Trade accountId="${cuenta}" currency="USD" assetCategory="STK" symbol="VOO" conid="1" isin="US1" listingExchange="ARCA" tradeID="1" ibOrderID="2" ibExecID="3" origTradeID="" tradeDate="20261120" tradeTime="103000" buySell="BUY" quantity="2" tradePrice="450" ibCommission="-1" ibCommissionCurrency="USD" levelOfDetail="EXECUTION" /></Trades>${openPositions ? '<OpenPositions />' : ''}</FlexStatement>`).join('');
  return { formato: 'xml', contenido: `<FlexQueryResponse><FlexStatements>${estados}</FlexStatements></FlexQueryResponse>` };
};
const Q_A = informeCon(['U1234567', 'U7654321']);
const Q_B = informeCon(['U1234567']);
const Q_F = informeCon(['U5550001']);
const Q_G = informeCon(['U1234567', 'U5550001']);

const cuentaDePortafolio = (id, userId = 'u-pro', isActive = true) => {
  almacen.set(clave('portfolioAccounts', id), { userId, name: id, isActive });
};

const asignar = (pares) => pares.map(([accountId, portfolioAccountId]) => ({ accountId, portfolioAccountId }));

const conexionesDe = (uid = 'u-pro') => (almacen.get(clave('ibkrConnections', uid)) || {}).connections || {};

/** Valida y guarda una conexión; devuelve su id. */
async function conectar({ uid = 'u-pro', token = T_A, informe = Q_A, asignaciones }) {
  mockObtenerInforme.mockResolvedValueOnce(informe);
  const { validationId } = await validateConnection(ctx(uid), { token, queryId: '900001', expiresOn: '2027-11-27' });
  const { connectionId } = await saveConnection(ctx(uid), { validationId, assignments: asignaciones });
  return connectionId;
}

/** Conexión base C1: T-A con Q-A, U1234567 → P1, U7654321 → P2. */
const conectarC1 = () => conectar({ asignaciones: asignar([['U1234567', 'P1'], ['U7654321', 'P2']]) });

async function rechazo(promesa) {
  try {
    await promesa;
  } catch (error) {
    return error;
  }
  throw new Error('se esperaba un rechazo');
}

beforeEach(() => {
  almacen.clear();
  contadorIds = 0;
  Object.keys(planes).forEach((uid) => delete planes[uid]);
  jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate'] });
  jest.setSystemTime(new Date('2026-11-27T15:00:00Z'));
  mockObtenerInforme.mockReset();
  mockCifrarToken.mockReset();
  mockCifrarToken.mockImplementation(async (token) => ({
    tokenCiphertext: Buffer.from(`cifrado-${token.slice(-4)}`).toString('base64'),
    kmsKey: 'projects/p/locations/us-central1/keyRings/portastock/cryptoKeys/ibkr-token/cryptoKeyVersions/1',
  }));
  ['P1', 'P2', 'P3'].forEach((id) => cuentaDePortafolio(id));
  // Historial de U-PRO: no debe cambiar con ninguna acción de la HU 8.1 (RN-8.1-I).
  almacen.set(clave('transactions', 'tx1'), { userId: 'u-pro', portfolioAccountId: 'P1', type: 'buy', ticker: 'VOO' });
  almacen.set(clave('assets', 'a1'), { portfolioAccount: 'P1', name: 'VOO', units: 3 });
});

afterEach(() => jest.useRealTimers());

const historial = () => [...almacen.entries()].filter(([k]) => k.startsWith('transactions/') || k.startsWith('assets/'));

// ---------------------------------------------------------------------------

describe('HU 8.1 — conectar (Escenario 1, QA-01, QA-03)', () => {
  it('QA-01: valida, lista U1234567 y al guardar queda activa con U1234567 → P1, sin registrar operaciones', async () => {
    const antes = historial();
    mockObtenerInforme.mockResolvedValueOnce(Q_B);

    const validacion = await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });

    expect(validacion.accounts).toEqual(['U1234567']);
    expect(validacion.missing).toEqual([]);
    expect(validacion.validationId).toEqual(expect.any(String));

    const guardado = await saveConnection(ctx(), { validationId: validacion.validationId, assignments: asignar([['U1234567', 'P1']]) });

    const conexion = conexionesDe()[guardado.connectionId];
    expect(conexion).toMatchObject({
      queryId: '900002',
      tokenLast4: '6666',
      expiresOn: '2027-11-27',
      accounts: asignar([['U1234567', 'P1']]),
      openPositionsIncluded: true,
    });
    expect(historial()).toEqual(antes);
  });

  it('QA-01: solo pide token y número de consulta: nunca usuario ni contraseña de IBKR', async () => {
    mockObtenerInforme.mockResolvedValueOnce(Q_B);

    await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });

    expect(Object.keys(mockObtenerInforme.mock.calls[0][0]).sort()).toEqual(['queryId', 'reservar', 'token']);
  });

  it('QA-03: con «no sincronizar» en una cuenta, la conexión se guarda con esa cuenta sin asignar', async () => {
    const id = await conectar({ asignaciones: asignar([['U1234567', 'P1'], ['U7654321', null]]) });

    expect(conexionesDe()[id].accounts).toEqual(asignar([['U1234567', 'P1'], ['U7654321', null]]));
  });

  it('QA-08: sin Open Positions avisa y se guarda igual', async () => {
    mockObtenerInforme.mockResolvedValueOnce(informeCon(['U1234567'], { openPositions: false }));

    const validacion = await validateConnection(ctx(), { token: T_A, queryId: '900005', expiresOn: '2027-11-27' });

    expect(validacion.warnings).toEqual(['sinOpenPositions']);
    expect(validacion.validationId).toEqual(expect.any(String));
  });
});

describe('HU 8.1 — el token queda protegido (Escenario 6, QA-12)', () => {
  it('el token se guarda cifrado en ibkrSecrets y en ningún otro documento en claro', async () => {
    const id = await conectarC1();

    const secreto = almacen.get(clave('ibkrSecrets', id));
    expect(secreto.tokenCiphertext).toBe(Buffer.from('cifrado-6666').toString('base64'));
    expect(secreto.userId).toBe('u-pro');
    expect(JSON.stringify([...almacen.values()])).not.toContain(T_A);
  });

  it('las respuestas al navegador no traen el token', async () => {
    mockObtenerInforme.mockResolvedValueOnce(Q_A);
    const validacion = await validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' });
    const guardado = await saveConnection(ctx(), { validationId: validacion.validationId, assignments: asignar([['U1234567', 'P1']]) });

    expect(JSON.stringify(validacion)).not.toContain(T_A);
    expect(JSON.stringify(guardado)).not.toContain(T_A);
  });

  it('ni los registros ni los errores de una validación fallida traen el token', async () => {
    const log = jest.spyOn(console, 'log').mockImplementation(() => {});
    const warn = jest.spyOn(console, 'warn').mockImplementation(() => {});
    const err = jest.spyOn(console, 'error').mockImplementation(() => {});
    mockObtenerInforme.mockRejectedValueOnce(new IbkrFlexError('tokenInvalido', 1015));
    mockObtenerInforme.mockRejectedValueOnce(new Error(`fetch failed ?t=${T_A}`));

    const e1 = await rechazo(validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' }));
    const e2 = await rechazo(validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' }));
    await conectarC1();

    const registros = [...log.mock.calls, ...warn.mock.calls, ...err.mock.calls].flat().map(String).join('\n');
    expect(registros).not.toContain(T_A);
    expect(JSON.stringify([e1.message, e1.details, e2.message, e2.details])).not.toContain(T_A);
    log.mockRestore(); warn.mockRestore(); err.mockRestore();
  });
});

describe('HU 8.1 — IBKR rechaza o no responde (Escenarios 2 y 4, QA-06, QA-09)', () => {
  it.each([
    ['tokenVencido', 1012, 'failed-precondition'],
    ['tokenInvalido', 1015, 'failed-precondition'],
    ['consultaInvalida', 1014, 'failed-precondition'],
    ['restriccionIp', 1013, 'failed-precondition'],
    ['cuentaInactiva', 1011, 'failed-precondition'],
    ['demasiadasPeticiones', 1018, 'unavailable'],
    ['demasiadosIntentos', 1025, 'unavailable'],
    ['ibkrNoDisponible', 1001, 'unavailable'],
    ['informeEnGeneracion', 1019, 'unavailable'],
  ])('%s (%i) → %s con la causa, y no se guarda nada', async (causa, codigo, code) => {
    mockObtenerInforme.mockRejectedValueOnce(new IbkrFlexError(causa, codigo));
    jest.spyOn(console, 'warn').mockImplementation(() => {});

    const error = await rechazo(validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' }));

    expect(error).toBeInstanceOf(HttpsError);
    expect(error.code).toBe(code);
    expect(error.details).toEqual({ causa, codigoIbkr: codigo });
    expect([...almacen.keys()].some((k) => k.startsWith('ibkrValidations/') || k.startsWith('ibkrConnections/'))).toBe(false);
    expect(mockCifrarToken).not.toHaveBeenCalled();
  });
});

describe('HU 8.1 — consulta incompleta (Escenario 3, QA-07)', () => {
  it('con faltantes no hay validationId ni se cifra el token: no se puede guardar', async () => {
    mockObtenerInforme.mockResolvedValueOnce({
      formato: 'xml',
      contenido: '<FlexQueryResponse><FlexStatements><FlexStatement accountId="U1234567" /></FlexStatements></FlexQueryResponse>',
    });

    const validacion = await validateConnection(ctx(), { token: T_A, queryId: '900003', expiresOn: '2027-11-27' });

    expect(validacion.validationId).toBeNull();
    expect(validacion.missing).toEqual([{ tipo: 'seccion', nombre: 'Trades' }]);
    expect(mockCifrarToken).not.toHaveBeenCalled();
  });

  it('DT-2: un informe en CSV lista el formato XML como faltante', async () => {
    mockObtenerInforme.mockResolvedValueOnce({ formato: 'noXml' });

    const validacion = await validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' });

    expect(validacion.validationId).toBeNull();
    expect(validacion.missing).toEqual([{ tipo: 'formato', nombre: 'XML' }]);
  });
});

describe('HU 8.1 — entrada (QA-11)', () => {
  it.each([
    [{ token: '', queryId: '900001', expiresOn: '2027-11-27' }, 'tokenRequerido'],
    [{ token: T_A, queryId: '', expiresOn: '2027-11-27' }, 'consultaRequerida'],
    [{ token: T_A, queryId: '900001', expiresOn: '' }, 'vencimientoInvalido'],
    [{ token: T_A, queryId: '900001', expiresOn: '2027-11-29' }, 'vencimientoInvalido'],
  ])('%o se rechaza sin consultar a IBKR', async (payload, causa) => {
    const error = await rechazo(validateConnection(ctx(), payload));

    expect(error.code).toBe('invalid-argument');
    expect(error.details.causa).toBe(causa);
    expect(mockObtenerInforme).not.toHaveBeenCalled();
  });
});

describe('HU 8.1 — una con una por petición directa (Escenario 5, QA-04, QA-05)', () => {
  it.each([
    ['dos cuentas de IBKR a P1', asignar([['U1234567', 'P1'], ['U7654321', 'P1']])],
    ['ninguna asignada', asignar([['U1234567', null], ['U7654321', null]])],
  ])('QA-04: el servidor rechaza %s y no guarda la conexión', async (_, asignaciones) => {
    mockObtenerInforme.mockResolvedValueOnce(Q_A);
    const { validationId } = await validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' });

    const error = await rechazo(saveConnection(ctx(), { validationId, assignments: asignaciones }));

    expect(error.code).toBe('invalid-argument');
    expect(error.details.causa).toBe('asignacionInvalida');
    expect(conexionesDe()).toEqual({});
  });

  it('QA-04 fila 3: P3 vinculada en otra conexión se rechaza', async () => {
    await conectar({ token: T_B, informe: Q_F, asignaciones: asignar([['U5550001', 'P3']]) });
    mockObtenerInforme.mockResolvedValueOnce(Q_A);
    const { validationId } = await validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' });

    const error = await rechazo(saveConnection(ctx(), { validationId, assignments: asignar([['U1234567', 'P3']]) }));

    expect(error.details.errores).toContain('La cuenta de portafolio P3 ya está vinculada en otra conexión');
    expect(Object.keys(conexionesDe())).toHaveLength(1);
  });

  it('QA-05: con C1, una segunda conexión con Q-G solo puede asignar U5550001; U1234567 → P2 se rechaza', async () => {
    const c1 = await conectarC1();
    mockObtenerInforme.mockResolvedValueOnce(Q_G);
    const { validationId } = await validateConnection(ctx(), { token: T_B, queryId: '900007', expiresOn: '2027-11-27' });

    const error = await rechazo(saveConnection(ctx(), { validationId, assignments: asignar([['U1234567', 'P2']]) }));
    expect(error.details.errores).toContain('La cuenta de IBKR U1234567 ya está sincronizada en otra conexión');

    const { connectionId } = await saveConnection(ctx(), { validationId, assignments: asignar([['U5550001', 'P3']]) });
    expect(conexionesDe()[connectionId].accounts).toEqual(asignar([['U1234567', null], ['U5550001', 'P3']]));
    expect(conexionesDe()[c1].accounts).toEqual(asignar([['U1234567', 'P1'], ['U7654321', 'P2']]));
  });

  it('QA-26: dos conexiones conviven, cada una con su token', async () => {
    const c1 = await conectarC1();
    const c2 = await conectar({ token: T_B, informe: Q_F, asignaciones: asignar([['U5550001', 'P3']]) });

    expect(conexionesDe()[c1].tokenLast4).toBe('6666');
    expect(conexionesDe()[c2].tokenLast4).toBe('7777');
  });

  it('una cuenta de portafolio de otro usuario no se puede asignar', async () => {
    cuentaDePortafolio('P-OTRO', 'u-otro');
    mockObtenerInforme.mockResolvedValueOnce(Q_B);
    const { validationId } = await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });

    const error = await rechazo(saveConnection(ctx(), { validationId, assignments: asignar([['U1234567', 'P-OTRO']]) }));

    expect(error.details.errores).toContain('La cuenta de portafolio P-OTRO no existe o no está activa');
  });
});

describe('HU 8.1 — guardar dos veces (QA-27)', () => {
  it('el segundo guardado con la misma validación devuelve la misma conexión: queda una sola', async () => {
    mockObtenerInforme.mockResolvedValueOnce(Q_B);
    const { validationId } = await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });
    const payload = { validationId, assignments: asignar([['U1234567', 'P1']]) };

    const primero = await saveConnection(ctx(), payload);
    const segundo = await saveConnection(ctx(), payload);

    expect(segundo).toEqual({ connectionId: primero.connectionId, renewed: false, alreadySaved: true });
    expect(Object.keys(conexionesDe())).toEqual([primero.connectionId]);
  });

  it('una validación de hace más de 30 minutos ya no se puede guardar', async () => {
    mockObtenerInforme.mockResolvedValueOnce(Q_B);
    const { validationId } = await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });
    jest.setSystemTime(new Date('2026-11-27T15:31:00Z'));

    const error = await rechazo(saveConnection(ctx(), { validationId, assignments: asignar([['U1234567', 'P1']]) }));

    expect(error.details.causa).toBe('validacionVencida');
    expect(almacen.has(clave('ibkrValidations', validationId))).toBe(false);
  });
});

describe('HU 8.1 — renovar (Escenario 8, QA-15, QA-16, QA-17)', () => {
  it('QA-15: con T-B y la misma consulta conserva las asignaciones y reemplaza el token', async () => {
    const c1 = await conectarC1();
    mockObtenerInforme.mockResolvedValueOnce(Q_A);

    const validacion = await validateConnection(ctx(), { token: T_B, queryId: '900001', expiresOn: '2027-11-27', connectionId: c1 });
    expect(validacion.accountsChanged).toBe(false);
    expect(validacion.removedAssignments).toEqual([]);

    const guardado = await saveConnection(ctx(), { validationId: validacion.validationId });

    expect(guardado).toEqual({ connectionId: c1, renewed: true });
    expect(conexionesDe()[c1]).toMatchObject({ tokenLast4: '7777', accounts: asignar([['U1234567', 'P1'], ['U7654321', 'P2']]) });
    expect(almacen.get(clave('ibkrSecrets', c1)).tokenCiphertext).toBe(Buffer.from('cifrado-7777').toString('base64'));
  });

  it('QA-16 confirmar: sin U7654321 en la consulta, al confirmar se quita esa asignación', async () => {
    const antes = historial();
    const c1 = await conectarC1();
    mockObtenerInforme.mockResolvedValueOnce(Q_B);
    const validacion = await validateConnection(ctx(), { token: T_B, queryId: '900002', expiresOn: '2027-11-27', connectionId: c1 });

    expect(validacion.removedAssignments).toEqual(asignar([['U7654321', 'P2']]));
    expect(validacion.accountsChanged).toBe(true);

    await saveConnection(ctx(), { validationId: validacion.validationId, confirmRemovedAssignments: true });

    expect(conexionesDe()[c1]).toMatchObject({ tokenLast4: '7777', accounts: asignar([['U1234567', 'P1']]) });
    expect(historial()).toEqual(antes);
  });

  it('QA-16 cancelar: sin confirmar, el servidor no guarda la renovación', async () => {
    const c1 = await conectarC1();
    mockObtenerInforme.mockResolvedValueOnce(Q_B);
    const validacion = await validateConnection(ctx(), { token: T_B, queryId: '900002', expiresOn: '2027-11-27', connectionId: c1 });

    const error = await rechazo(saveConnection(ctx(), { validationId: validacion.validationId }));

    expect(error.details).toEqual({ causa: 'asignacionesPorConfirmar', removedAssignments: asignar([['U7654321', 'P2']]) });
    expect(conexionesDe()[c1]).toMatchObject({ tokenLast4: '6666', accounts: asignar([['U1234567', 'P1'], ['U7654321', 'P2']]) });
  });

  it.each([1015, 1012])('QA-17: si IBKR rechaza el token nuevo (%i), C1 no cambia', async (codigo) => {
    jest.spyOn(console, 'warn').mockImplementation(() => {});
    const c1 = await conectarC1();
    const antes = copiar(conexionesDe()[c1]);
    const secretoAntes = copiar(almacen.get(clave('ibkrSecrets', c1)));
    mockObtenerInforme.mockRejectedValueOnce(new IbkrFlexError(codigo === 1015 ? 'tokenInvalido' : 'tokenVencido', codigo));

    await rechazo(validateConnection(ctx(), { token: T_B, queryId: '900001', expiresOn: '2027-11-27', connectionId: c1 }));

    expect(conexionesDe()[c1]).toEqual(antes);
    expect(almacen.get(clave('ibkrSecrets', c1))).toEqual(secretoAntes);
  });
});

describe('HU 8.1 — editar asignaciones (QA-18)', () => {
  it('mueve U1234567 a P3 y U7654321 a «no sincronizar» sin consultar a IBKR ni tocar el historial', async () => {
    const c1 = await conectarC1();
    const antes = historial();
    mockObtenerInforme.mockClear();

    await updateAssignments(ctx(), { connectionId: c1, assignments: asignar([['U1234567', 'P3'], ['U7654321', null]]) });

    expect(conexionesDe()[c1].accounts).toEqual(asignar([['U1234567', 'P3'], ['U7654321', null]]));
    expect(mockObtenerInforme).not.toHaveBeenCalled();
    expect(historial()).toEqual(antes);
  });

  it('QA-20 fila 2: tras quedar sin cuentas, asignar U7654321 → P2 la vuelve a activar', async () => {
    const c1 = await conectar({ asignaciones: asignar([['U1234567', 'P1'], ['U7654321', null]]) });
    const conexion = conexionesDe()[c1];
    almacen.set(clave('ibkrConnections', 'u-pro'), {
      userId: 'u-pro',
      connections: { [c1]: { ...conexion, accounts: asignar([['U1234567', null], ['U7654321', null]]) } },
    });

    await updateAssignments(ctx(), { connectionId: c1, assignments: asignar([['U7654321', 'P2']]) });

    expect(conexionesDe()[c1].accounts).toEqual(asignar([['U1234567', null], ['U7654321', 'P2']]));
  });
});

describe('HU 8.1 — desconectar (Escenario 9, QA-19)', () => {
  it('borra la conexión y su token cifrado, sin tocar el historial', async () => {
    const c1 = await conectarC1();
    const antes = historial();

    const resultado = await disconnect(ctx(), { connectionId: c1 });

    expect(resultado).toEqual({ connectionId: c1, disconnected: true });
    expect(conexionesDe()).toEqual({});
    expect(almacen.has(clave('ibkrSecrets', c1))).toBe(false);
    expect(historial()).toEqual(antes);
  });

  it('volver a conectar crea una conexión nueva, sin restos de la anterior', async () => {
    const c1 = await conectarC1();
    await disconnect(ctx(), { connectionId: c1 });

    const nueva = await conectarC1();

    expect(nueva).not.toBe(c1);
    expect(Object.keys(conexionesDe())).toEqual([nueva]);
  });
});

describe('HU 8.1 — solo yo administro mis conexiones (Escenario 6, QA-13)', () => {
  it.each([
    ['renovar', (c1) => validateConnection(ctx('u-otro'), { token: T_B, queryId: '900001', expiresOn: '2027-11-27', connectionId: c1 })],
    ['editar asignaciones', (c1) => updateAssignments(ctx('u-otro'), { connectionId: c1, assignments: asignar([['U1234567', 'P-OTRO']]) })],
  ])('U-OTRO no puede %s C1: not-found y C1 intacta', async (_, accion) => {
    const c1 = await conectarC1();
    const antes = copiar(conexionesDe()[c1]);
    mockObtenerInforme.mockClear();

    const error = await rechazo(accion(c1));

    expect(error.code).toBe('not-found');
    expect(conexionesDe()[c1]).toEqual(antes);
    expect(mockObtenerInforme).not.toHaveBeenCalled();
  });

  it('U-OTRO no puede desconectar C1', async () => {
    const c1 = await conectarC1();

    const resultado = await disconnect(ctx('u-otro'), { connectionId: c1 });

    expect(resultado.disconnected).toBe(false);
    expect(conexionesDe()[c1]).toBeDefined();
    expect(almacen.has(clave('ibkrSecrets', c1))).toBe(true);
  });

  it('U-OTRO no puede guardar con una validación de U-PRO', async () => {
    mockObtenerInforme.mockResolvedValueOnce(Q_B);
    const { validationId } = await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });

    const error = await rechazo(saveConnection(ctx('u-otro'), { validationId, assignments: asignar([['U1234567', 'P1']]) }));

    expect(error.details.causa).toBe('validacionVencida');
    expect(conexionesDe('u-otro')).toEqual({});
  });
});

describe('HU 8.1 — plan Pro y Lifetime (Escenarios 11 y 12, QA-21 a QA-24)', () => {
  it('QA-22: el plan Free no valida ni guarda, y IBKR no recibe nada', async () => {
    planes['u-free'] = 'free';

    const e1 = await rechazo(validateConnection(ctx('u-free'), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' }));
    const e2 = await rechazo(saveConnection(ctx('u-free'), { validationId: 'x', assignments: [] }));

    expect(e1.code).toBe('permission-denied');
    expect(e2.code).toBe('permission-denied');
    expect(mockObtenerInforme).not.toHaveBeenCalled();
    expect(almacen.has(clave('ibkrConnections', 'u-free'))).toBe(false);
  });

  it.each(['u-life', 'u-trial'])('QA-21: %s conecta como QA-01', async (uid) => {
    cuentaDePortafolio(`P-${uid}`, uid);

    const id = await conectar({ uid, informe: Q_B, asignaciones: asignar([['U1234567', `P-${uid}`]]) });

    expect(conexionesDe(uid)[id].accounts).toEqual(asignar([['U1234567', `P-${uid}`]]));
  });

  it('QA-24: en pausa por plan no se puede renovar ni editar; sí desconectar', async () => {
    const c1 = await conectarC1();
    planes['u-pro'] = 'free';

    const renovar = await rechazo(validateConnection(ctx(), { token: T_B, queryId: '900001', expiresOn: '2027-11-27', connectionId: c1 }));
    const editar = await rechazo(updateAssignments(ctx(), { connectionId: c1, assignments: asignar([['U1234567', 'P3']]) }));
    expect(renovar.code).toBe('permission-denied');
    expect(editar.code).toBe('permission-denied');
    expect(conexionesDe()[c1].accounts).toEqual(asignar([['U1234567', 'P1'], ['U7654321', 'P2']]));

    await disconnect(ctx(), { connectionId: c1 });
    expect(conexionesDe()).toEqual({});
  });

  it('QA-23: al volver a Pro la conexión sigue intacta, sin pegar el token ni reasignar', async () => {
    const c1 = await conectarC1();
    const antes = copiar(conexionesDe()[c1]);
    planes['u-pro'] = 'free';
    planes['u-pro'] = 'pro';

    await updateAssignments(ctx(), { connectionId: c1, assignments: asignar([['U1234567', 'P1'], ['U7654321', 'P2']]) });

    expect(conexionesDe()[c1]).toMatchObject({ tokenLast4: antes.tokenLast4, accounts: antes.accounts });
  });
});

describe('HU 8.1 — publicación controlada (Escenario 13, QA-25)', () => {
  it('un usuario fuera de la lista no valida ni guarda, sin consultar a IBKR; al agregarlo, conecta', async () => {
    almacen.set(clave('featureRollouts', 'brokerSync'), { allowedUids: ['u-pro'] });
    cuentaDePortafolio('P-NOAUT', 'u-noaut');

    const e1 = await rechazo(validateConnection(ctx('u-noaut'), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' }));
    const e2 = await rechazo(saveConnection(ctx('u-noaut'), { validationId: 'x', assignments: [] }));
    expect(e1.code).toBe('permission-denied');
    expect(e1.details).toEqual({ causa: 'noAutorizado' });
    expect(e2.details).toEqual({ causa: 'noAutorizado' });
    expect(mockObtenerInforme).not.toHaveBeenCalled();

    almacen.set(clave('featureRollouts', 'brokerSync'), { allowedUids: ['u-pro', 'u-noaut'] });
    const id = await conectar({ uid: 'u-noaut', informe: Q_B, asignaciones: asignar([['U1234567', 'P-NOAUT']]) });
    expect(conexionesDe('u-noaut')[id]).toBeDefined();
  });

  it('DT-4: sin el documento de la lista, la integración está abierta a Pro y Lifetime', async () => {
    const id = await conectarC1();
    expect(conexionesDe()[id]).toBeDefined();
  });

  it('DT-4: un documento sin lista válida cierra la integración', async () => {
    almacen.set(clave('featureRollouts', 'brokerSync'), { allowedUids: 'u-pro' });

    const error = await rechazo(validateConnection(ctx(), { token: T_A, queryId: '900001', expiresOn: '2027-11-27' }));

    expect(error.details).toEqual({ causa: 'noAutorizado' });
  });

  it('un usuario fuera de la lista puede desconectar lo que ya tenía', async () => {
    const c1 = await conectarC1();
    almacen.set(clave('featureRollouts', 'brokerSync'), { allowedUids: [] });

    const resultado = await disconnect(ctx(), { connectionId: c1 });

    expect(resultado.disconnected).toBe(true);
  });
});

describe('HU 8.1 — validaciones pendientes', () => {
  it('al validar se borran las validaciones vencidas del usuario', async () => {
    mockObtenerInforme.mockResolvedValue(Q_B);
    const { validationId: vieja } = await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });
    jest.setSystemTime(new Date('2026-11-27T15:45:00Z'));

    const { validationId: nueva } = await validateConnection(ctx(), { token: T_A, queryId: '900002', expiresOn: '2027-11-27' });

    expect(almacen.has(clave('ibkrValidations', vieja))).toBe(false);
    expect(almacen.has(clave('ibkrValidations', nueva))).toBe(true);
  });
});

describe('HU 8.1 — router ibkrOperations', () => {
  it('expone las cuatro acciones de la HU 8.1, las dos de la HU 8.2.1, las tres de la bandeja (HU 8.3.1), la de la HU 8.3.2 y la de la HU 8.3.3', () => {
    expect(VALID_ACTIONS).toEqual([
      'validateConnection', 'saveConnection', 'updateAssignments', 'disconnect', 'startRead', 'listReadTrades',
      'listInbox', 'discardTrade', 'undoDecision', 'indicateCommission', 'applyAnnulment',
    ]);
  });

  it('HU 8.3.3: aplicar una anulación admite 30 por minuto (DT-7)', () => {
    expect(RATE_LIMITS[RATE_LIMIT_KEYS.applyAnnulment].limit).toBe(30);
  });

  it('HU 8.3.2: indicar la comisión admite 30 por minuto (DT-7)', () => {
    expect(RATE_LIMITS[RATE_LIMIT_KEYS.indicateCommission].limit).toBe(30);
  });

  it('HU 8.3.1: ver la bandeja admite 60 por minuto; descartar y deshacer, 30', () => {
    expect(RATE_LIMITS[RATE_LIMIT_KEYS.listInbox].limit).toBe(60);
    expect(RATE_LIMITS[RATE_LIMIT_KEYS.discardTrade].limit).toBe(30);
    expect(RATE_LIMITS[RATE_LIMIT_KEYS.undoDecision].limit).toBe(30);
  });

  it('cada acción tiene su límite propio de IBKR', () => {
    VALID_ACTIONS.forEach((accion) => {
      expect(RATE_LIMIT_KEYS[accion]).toMatch(/^ibkr/);
      expect(RATE_LIMITS[RATE_LIMIT_KEYS[accion]].windowMs).toBe(60000);
    });
    ['validateConnection', 'saveConnection', 'updateAssignments', 'disconnect', 'startRead'].forEach((accion) => {
      expect(RATE_LIMITS[RATE_LIMIT_KEYS[accion]].limit).toBe(10);
    });
  });
});
