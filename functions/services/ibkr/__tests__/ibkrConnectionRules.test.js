/**
 * HU 8.1 — Reglas de una conexión (RN-8.1-E, RN-8.1-G, Escenarios 5 y 8).
 *
 * Datos de `qa.md`: cuentas de IBKR U1234567, U7654321, U5550001 y cuentas de
 * portafolio P1, P2, P3.
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/qa.md (QA-04, QA-05, QA-11, QA-16, QA-26)
 */

const {
  motivoDeVencimientoInvalido,
  asignacionesQueSePierden,
  conservarAsignaciones,
  validarAsignaciones,
  hoyEnZona,
} = require('../ibkrConnectionRules');

const HOY = '2026-11-27';
const ACTIVAS = new Set(['P1', 'P2', 'P3']);

const asignar = (pares) => pares.map(([accountId, portfolioAccountId]) => ({ accountId, portfolioAccountId }));

/** Valida asignaciones con overrides de lo que no importa a cada caso. */
const validar = (overrides = {}) => validarAsignaciones({
  cuentasIbkr: ['U1234567', 'U7654321'],
  asignaciones: [],
  cuentasDePortafolioActivas: ACTIVAS,
  otrasConexiones: [],
  ...overrides,
});

describe('motivoDeVencimientoInvalido — RN-8.1-G (QA-11)', () => {
  it.each([
    ['2026-11-28', 'mañana, el mínimo'],
    ['2027-11-27', '1 año, el máximo'],
    ['2027-11-28', '1 año + 1 día: holgura de zona horaria del servidor'],
    ['2026-11-27', 'hoy: holgura de zona horaria del servidor'],
  ])('acepta %s (%s)', (fecha) => {
    expect(motivoDeVencimientoInvalido(fecha, HOY)).toBeNull();
  });

  it.each([
    [undefined, 'formato'],
    ['', 'formato'],
    ['27/11/2027', 'formato'],
    ['2027-02-30', 'no es válida'],
    ['2026-11-26', 'mínimo mañana'],
    ['2027-11-29', 'superar 1 año'],
  ])('rechaza %s', (fecha, motivo) => {
    expect(motivoDeVencimientoInvalido(fecha, HOY)).toContain(motivo);
  });

  it('hoy se cuenta en Nueva York', () => {
    // 2026-11-28 03:00 UTC son las 22:00 del 27 en Nueva York.
    expect(hoyEnZona(new Date('2026-11-28T03:00:00Z'))).toBe('2026-11-27');
  });
});

describe('validarAsignaciones — una con una (Escenario 5)', () => {
  it('QA-03: U1234567 → P1 y U7654321 → P2 es válido', () => {
    const { errores, cuentas } = validar({ asignaciones: asignar([['U1234567', 'P1'], ['U7654321', 'P2']]) });

    expect(errores).toEqual([]);
    expect(cuentas).toEqual(asignar([['U1234567', 'P1'], ['U7654321', 'P2']]));
  });

  it('QA-03: una cuenta sin enviar queda en «no sincronizar»', () => {
    const { errores, cuentas } = validar({ asignaciones: asignar([['U1234567', 'P1']]) });

    expect(errores).toEqual([]);
    expect(cuentas).toEqual(asignar([['U1234567', 'P1'], ['U7654321', null]]));
  });

  it('QA-04 fila 1: dos cuentas de IBKR a la misma cuenta de portafolio', () => {
    const { errores } = validar({ asignaciones: asignar([['U1234567', 'P1'], ['U7654321', 'P1']]) });

    expect(errores).toEqual(['La cuenta de portafolio P1 no puede recibir dos cuentas de IBKR']);
  });

  it('QA-04 fila 2: ninguna asignada', () => {
    const { errores } = validar({ asignaciones: asignar([['U1234567', null], ['U7654321', null]]) });

    expect(errores).toEqual(['Asigna al menos una cuenta de IBKR a una cuenta de portafolio']);
  });

  it('QA-04 fila 3: una cuenta de portafolio vinculada en otra conexión', () => {
    const { errores } = validar({
      asignaciones: asignar([['U1234567', 'P3']]),
      otrasConexiones: [{ accounts: asignar([['U5550001', 'P3']]) }],
    });

    expect(errores).toEqual(['La cuenta de portafolio P3 ya está vinculada en otra conexión']);
  });

  it('QA-05: una cuenta de IBKR ya asignada en otra conexión', () => {
    const { errores } = validar({
      cuentasIbkr: ['U1234567', 'U5550001'],
      asignaciones: asignar([['U1234567', 'P2'], ['U5550001', 'P3']]),
      otrasConexiones: [{ accounts: asignar([['U1234567', 'P1'], ['U7654321', 'P2']]) }],
    });

    expect(errores).toContain('La cuenta de IBKR U1234567 ya está sincronizada en otra conexión');
  });

  it('QA-05: en otra conexión «no sincronizar» no reserva la cuenta de IBKR', () => {
    const { errores } = validar({
      cuentasIbkr: ['U1234567'],
      asignaciones: asignar([['U1234567', 'P3']]),
      otrasConexiones: [{ accounts: asignar([['U1234567', null]]) }],
    });

    expect(errores).toEqual([]);
  });

  it('QA-26: una segunda conexión con otra cuenta y otra cuenta de portafolio es válida', () => {
    const { errores } = validar({
      cuentasIbkr: ['U5550001'],
      asignaciones: asignar([['U5550001', 'P3']]),
      otrasConexiones: [{ accounts: asignar([['U1234567', 'P1'], ['U7654321', 'P2']]) }],
    });

    expect(errores).toEqual([]);
  });

  it('rechaza una cuenta de portafolio que no es del usuario o no está activa', () => {
    const { errores } = validar({ asignaciones: asignar([['U1234567', 'P-AJENA']]) });

    expect(errores).toContain('La cuenta de portafolio P-AJENA no existe o no está activa');
  });

  it('rechaza una cuenta de IBKR que no vino en la consulta', () => {
    const { errores } = validar({ asignaciones: asignar([['U9999999', 'P1']]) });

    expect(errores).toContain('La cuenta de IBKR U9999999 no viene en la consulta');
  });

  it('rechaza una lista mal formada', () => {
    expect(validar({ asignaciones: 'P1' }).errores).toEqual(['Las asignaciones deben ser una lista']);
  });
});

describe('renovar — Escenario 8 (QA-15, QA-16)', () => {
  const actuales = asignar([['U1234567', 'P1'], ['U7654321', 'P2']]);

  it('QA-15: con la misma consulta se conservan todas', () => {
    expect(asignacionesQueSePierden(actuales, ['U1234567', 'U7654321'])).toEqual([]);
    expect(conservarAsignaciones(actuales, ['U1234567', 'U7654321'])).toEqual(actuales);
  });

  it('QA-16: si U7654321 ya no viene, esa asignación se pierde', () => {
    expect(asignacionesQueSePierden(actuales, ['U1234567'])).toEqual(asignar([['U7654321', 'P2']]));
    expect(conservarAsignaciones(actuales, ['U1234567'])).toEqual(asignar([['U1234567', 'P1']]));
  });

  it('una cuenta en «no sincronizar» que desaparece no es una pérdida', () => {
    expect(asignacionesQueSePierden(asignar([['U1234567', 'P1'], ['U7654321', null]]), ['U1234567'])).toEqual([]);
  });

  it('una cuenta nueva en la consulta llega sin asignar', () => {
    expect(conservarAsignaciones(actuales, ['U1234567', 'U7654321', 'U5550001']))
      .toEqual([...actuales, { accountId: 'U5550001', portfolioAccountId: null }]);
  });
});

// ---------------------------------------------------------------------------
// HU 8.2.1 — Reglas de la lectura
// @see platform-docs/stories/8.2.1-leer-ultimo-ano-ibkr/qa.md (QA-05, QA-10, QA-11, QA-16)
// ---------------------------------------------------------------------------

const {
  estadoDeConexion,
  esUtilizable,
  rangoDeLectura,
  motivoDeFechaDesdeInvalida,
  lecturaEnCurso,
  cuentasNuevas,
} = require('../ibkrConnectionRules');

describe('estadoDeConexion en el servidor — HU 8.2.1 RN-8.2-J (QA-11)', () => {
  const activas = new Set(['P1', 'P2']);
  const c1 = (overrides = {}) => ({
    expiresOn: '2027-11-27',
    accounts: [{ accountId: 'U1234567', portfolioAccountId: 'P1' }, { accountId: 'U7654321', portfolioAccountId: 'P2' }],
    ...overrides,
  });
  const estado = (conexion) => estadoDeConexion(conexion, { hoy: '2026-11-27', cuentasActivas: activas });

  it.each([
    ['activa', c1(), true],
    ['porVencer', c1({ expiresOn: '2026-12-05' }), true],
    ['requiereRenovar', c1({ expiresOn: '2026-11-26' }), false],
    ['requiereRenovar', c1({ tokenRejectedAt: '2026-11-27T10:00:00.000Z' }), false],
    ['sinCuentas', c1({ accounts: [{ accountId: 'U1234567', portfolioAccountId: null }] }), false],
    ['sinCuentas', c1({ accounts: [{ accountId: 'U1234567', portfolioAccountId: 'P-BORRADA' }] }), false],
  ])('%s → utilizable: %s', (esperado, conexion, utilizable) => {
    expect(estado(conexion)).toBe(esperado);
    expect(esUtilizable(estado(conexion))).toBe(utilizable);
  });

  it('DT-5: el token rechazado manda aunque el vencimiento esté lejos', () => {
    expect(estado(c1({ expiresOn: '2027-11-27', tokenRejectedAt: '2026-11-27T10:00:00.000Z' }))).toBe('requiereRenovar');
  });
});

describe('fecha «desde» — HU 8.2.1 RN-8.2.1-A (QA-05)', () => {
  it('hoy 2026-11-27: propone 2026-08-29 y deja elegir del 2025-11-27 a hoy', () => {
    expect(rangoDeLectura('2026-11-27')).toEqual({ min: '2025-11-27', max: '2026-11-27', propuesta: '2026-08-29' });
  });

  it.each([
    ['2026-08-29', null],
    ['2025-11-27', null],
    ['2026-11-27', null],
  ])('%s es válida', (desde, esperado) => {
    expect(motivoDeFechaDesdeInvalida(desde, '2026-11-27')).toBe(esperado);
  });

  it('con un día de holgura por la zona del navegador, más allá se rechaza', () => {
    expect(motivoDeFechaDesdeInvalida('2025-11-26', '2026-11-27')).toBeNull();
    expect(motivoDeFechaDesdeInvalida('2025-11-25', '2026-11-27')).toMatch(/365 días/);
    expect(motivoDeFechaDesdeInvalida('2026-11-28', '2026-11-27')).toBeNull();
    expect(motivoDeFechaDesdeInvalida('2026-11-29', '2026-11-27')).toMatch(/posterior a hoy/);
  });

  it.each([[''], [null], ['27/11/2026'], ['2026-02-30']])('rechaza %s', (desde) => {
    expect(motivoDeFechaDesdeInvalida(desde, '2026-11-27')).not.toBeNull();
  });
});

describe('una lectura a la vez — HU 8.2.1 RN-8.2.1-B (QA-09, QA-10)', () => {
  const pedida = Date.parse('2026-11-27T15:00:00.000Z');
  const lectura = (status) => ({ status, requestedAt: '2026-11-27T15:00:00.000Z' });

  it('en cola o leyendo bloquea', () => {
    expect(lecturaEnCurso(lectura('enCola'), pedida + 10_000)).toBe(true);
    expect(lecturaEnCurso(lectura('leyendo'), pedida + 60_000)).toBe(true);
  });

  it('QA-10 fila 2: a 1 minuto sigue en curso; fila 3: a 2 minutos ya no bloquea', () => {
    expect(lecturaEnCurso(lectura('leyendo'), pedida + 60_000)).toBe(true);
    expect(lecturaEnCurso(lectura('leyendo'), pedida + 120_000)).toBe(false);
  });

  it('terminada, fallida o sin lectura no bloquea', () => {
    expect(lecturaEnCurso(lectura('terminada'), pedida)).toBe(false);
    expect(lecturaEnCurso(lectura('fallida'), pedida)).toBe(false);
    expect(lecturaEnCurso(null, pedida)).toBe(false);
  });
});

describe('cuentas nuevas — HU 8.2.1 RN-8.2.1-E (QA-16)', () => {
  it('U5550002 en la consulta y no en la conexión es nueva', () => {
    const conexion = [{ accountId: 'U1234567' }, { accountId: 'U7654321' }];

    expect(cuentasNuevas(conexion, ['U1234567', 'U7654321', 'U5550002'])).toEqual(['U5550002']);
  });

  it('marcada «no sincronizar», ya no es nueva', () => {
    const conexion = [{ accountId: 'U1234567' }, { accountId: 'U5550002', portfolioAccountId: null }];

    expect(cuentasNuevas(conexion, ['U1234567', 'U5550002'])).toEqual([]);
  });
});
