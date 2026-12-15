/**
 * HU 8.3.1 — Reglas de la Bandeja de operaciones: huella, relectura,
 * descartar, deshacer, contador y forma de la fila.
 *
 * Datos de `qa.md` (lectura base de C1): T6 (VUAA, comisión en GBP) y T9
 * (AAPL, anula 4419382900 y comisión en EUR).
 *
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/qa.md
 */

const {
  ESTADOS_DE_DECISION,
  NOTAS,
  huellaDeOperacion,
  fusionarRelectura,
  descartar,
  deshacer,
  cambioDePendientes,
  ajustarPendientes,
  pendientesPorCuenta,
  filaDeLaBandeja,
} = require('../ibkrInboxRules');
const { clasificarOperacion } = require('../ibkrTradeClassification');

const AHORA = '2026-11-30T16:20:00.000Z';
const DESPUES = '2026-12-01T07:02:00.000Z';

/** Una operación leída en el formato único, ya clasificada como la guarda el worker. */
const leida = (overrides = {}) => {
  const operacion = {
    tradeId: '4419382730', orderId: 'o1', executionId: 'e1', accountId: 'U7654321', symbol: 'VUAA', conid: '1',
    isin: 'IE00BFMXXD54', listingExchange: 'LSEETF', assetClass: 'STK', tradeDate: '2026-11-18',
    tradeTime: '09:05:00', side: 'compra', quantity: 10, price: 104.88, currency: 'USD', commission: 1.7,
    commissionCurrency: 'GBP', originalTradeId: null,
    ...overrides,
  };
  return { ...operacion, ...clasificarOperacion(operacion) };
};

const T6 = () => leida();
const T9 = () => leida({
  tradeId: '4419382901', accountId: 'U1234567', symbol: 'AAPL', listingExchange: 'NASDAQ', tradeDate: '2026-11-21',
  side: 'venta', quantity: 2, price: 228.1, commission: 0.9, commissionCurrency: 'EUR', originalTradeId: '4419382900',
});

/** T6 guardada y descartada por U-PRO. */
const t6Descartada = () => {
  const guardada = fusionarRelectura(null, T6(), '2026-11-27T16:00:00.000Z');
  const { documento } = descartar(guardada, { uid: 'u-pro', ahora: AHORA, id: 'd-1' });
  return { ...guardada, ...documento };
};

describe('huellaDeOperacion — DT-8', () => {
  it('es la misma para los mismos datos de IBKR, aunque cambien el estado, los motivos o el orden', () => {
    const base = T6();
    expect(huellaDeOperacion({ ...base, status: 'descartada', reasons: [], sortKey: 'x', lastReadAt: AHORA }))
      .toBe(huellaDeOperacion(base));
  });

  it('cambia si cambia la comisión: 1.70 GBP frente a 1.80 GBP', () => {
    expect(huellaDeOperacion(T6())).not.toBe(huellaDeOperacion(leida({ commission: 1.8 })));
  });

  it('cambia si cambia la divisa de la comisión, la fecha o la cuenta', () => {
    const base = huellaDeOperacion(T6());
    expect(huellaDeOperacion(leida({ commissionCurrency: 'USD' }))).not.toBe(base);
    expect(huellaDeOperacion(leida({ tradeDate: '2026-11-19' }))).not.toBe(base);
    expect(huellaDeOperacion(leida({ accountId: 'U1234567' }))).not.toBe(base);
  });
});

describe('descartar — Escenario 2, RN-8.3-F, RN-8.3-B (QA-02)', () => {
  it('deja T6 descartada con quién, cuándo y qué decidió, y conserva su motivo', () => {
    const guardada = fusionarRelectura(null, T6(), '2026-11-27T16:00:00.000Z');

    const { cambio, documento } = descartar(guardada, { uid: 'u-pro', ahora: AHORA, id: 'd-1' });

    expect(cambio).toBe(true);
    expect(documento.status).toBe('descartada');
    expect(documento.decision).toEqual({
      id: 'd-1',
      action: 'descartar',
      state: 'vigente',
      decidedAt: AHORA,
      decidedBy: 'u-pro',
      previous: { status: 'requiereRevision', reviewNote: null },
    });
    expect({ ...guardada, ...documento }.reasons).toEqual([{ code: 'comisionEnOtraDivisa', currency: 'GBP' }]);
  });

  it('no descarta lo que no está pendiente: ya descartada, lista o no compatible (DT-6)', () => {
    expect(descartar(t6Descartada(), { uid: 'u-pro', ahora: DESPUES, id: 'd-2' })).toEqual({ cambio: false });
    expect(descartar(leida({ commissionCurrency: 'USD' }), { uid: 'u-pro', ahora: AHORA, id: 'd-2' }))
      .toEqual({ cambio: false });
    expect(descartar(leida({ assetClass: 'OPT' }), { uid: 'u-pro', ahora: AHORA, id: 'd-2' }))
      .toEqual({ cambio: false });
  });

  it('una decisión «reemplazada por IBKR» deja su sitio a la nueva y pasa a la traza', () => {
    const conReemplazada = { ...T6(), decision: { id: 'd-0', state: 'reemplazadaPorIbkr' }, decisionLog: [] };

    const { documento } = descartar(conReemplazada, { uid: 'u-pro', ahora: AHORA, id: 'd-1' });

    expect(documento.decision.id).toBe('d-1');
    expect(documento.decisionLog).toEqual([{ id: 'd-0', state: 'reemplazadaPorIbkr' }]);
  });
});

describe('deshacer — Escenario 3, RN-8.3-G (QA-03, QA-04)', () => {
  it('devuelve T9 a Pendientes con sus dos motivos y deja la decisión en la traza', () => {
    const guardada = fusionarRelectura(null, T9(), '2026-11-27T16:00:00.000Z');
    const descartada = { ...guardada, ...descartar(guardada, { uid: 'u-pro', ahora: AHORA, id: 'd-9' }).documento };

    const { cambio, documento } = deshacer(descartada, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-9' });
    const despues = { ...descartada, ...documento };

    expect(cambio).toBe(true);
    expect(despues.status).toBe('requiereRevision');
    expect(despues.reasons).toEqual([
      { code: 'anula', tradeId: '4419382900' },
      { code: 'comisionEnOtraDivisa', currency: 'EUR' },
    ]);
    expect(despues.decision).toBeNull();
    expect(despues.decisionLog).toEqual([
      expect.objectContaining({ id: 'd-9', state: 'deshecha', undoneAt: DESPUES, undoneBy: 'u-pro' }),
    ]);
  });

  it('deshacer dos veces no tiene efecto doble: la segunda no cambia nada (QA-04)', () => {
    const descartada = t6Descartada();
    const primera = { ...descartada, ...deshacer(descartada, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-1' }).documento };

    expect(deshacer(primera, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-1' })).toEqual({ cambio: false });
  });

  it('con otro id de decisión, o con una decisión reemplazada por IBKR, no cambia nada', () => {
    expect(deshacer(t6Descartada(), { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-otro' })).toEqual({ cambio: false });
    const reemplazada = { ...T6(), decision: { id: 'd-1', state: 'reemplazadaPorIbkr' } };
    expect(deshacer(reemplazada, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-1' })).toEqual({ cambio: false });
  });

  it('restaura la nota «IBKR cambió esta operación» que tenía antes de descartarla', () => {
    const conNota = { ...T6(), reviewNote: NOTAS.ibkrCambio };
    const descartada = { ...conNota, ...descartar(conNota, { uid: 'u-pro', ahora: AHORA, id: 'd-1' }).documento };

    expect(descartada.reviewNote).toBeNull();
    expect(deshacer(descartada, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-1' }).documento.reviewNote)
      .toBe('ibkrCambio');
  });
});

describe('fusionarRelectura — Escenario 4, RN-8.3-I (QA-05)', () => {
  it('una operación nueva se guarda con su huella y sin decisión', () => {
    const guardada = fusionarRelectura(null, T6(), AHORA);

    expect(guardada).toMatchObject({ status: 'requiereRevision', decision: null, decisionLog: [], reviewNote: null });
    expect(guardada.dataHash).toBe(huellaDeOperacion(T6()));
  });

  it('a) comisión 1.80 GBP: sigue requiriendo revisión, el descarte se deshace y vuelve con «IBKR cambió»', () => {
    const resultado = fusionarRelectura(t6Descartada(), leida({ commission: 1.8 }), DESPUES);

    expect(resultado.status).toBe('requiereRevision');
    expect(resultado.reasons).toEqual([{ code: 'comisionEnOtraDivisa', currency: 'GBP' }]);
    expect(resultado.reviewNote).toBe('ibkrCambio');
    expect(resultado.decision).toBeNull();
    expect(resultado.decisionLog).toEqual([
      expect.objectContaining({ id: 'd-1', state: ESTADOS_DE_DECISION.deshechaPorIbkr, endedAt: DESPUES }),
    ]);
  });

  it('b) comisión 1.70 USD: queda lista y el descarte queda «reemplazado por IBKR»', () => {
    const resultado = fusionarRelectura(t6Descartada(), leida({ commissionCurrency: 'USD' }), DESPUES);

    expect(resultado.status).toBe('lista');
    expect(resultado.reasons).toEqual([]);
    expect(resultado.reviewNote).toBeNull();
    expect(resultado.decision).toMatchObject({ id: 'd-1', state: 'reemplazadaPorIbkr', replacedAt: DESPUES });
  });

  it('c) los mismos datos: sigue descartada, con su decisión vigente', () => {
    const descartada = t6Descartada();

    const resultado = fusionarRelectura(descartada, T6(), DESPUES);

    expect(resultado.status).toBe('descartada');
    expect(resultado.decision).toEqual(descartada.decision);
  });

  it('DT-7: si IBKR cambia el tipo de activo a opción, toma «no compatible» y la decisión queda reemplazada', () => {
    const resultado = fusionarRelectura(t6Descartada(), leida({ assetClass: 'OPT' }), DESPUES);

    expect(resultado.status).toBe('noCompatible');
    expect(resultado.decision.state).toBe('reemplazadaPorIbkr');
  });

  it('DT-8: una operación leída antes de esta HU (sin huella guardada) se compara con sus propios datos', () => {
    const { dataHash, ...sinHuella } = t6Descartada();

    expect(fusionarRelectura(sinHuella, T6(), DESPUES).status).toBe('descartada');
  });

  it('una decisión reemplazada se conserva como historial aunque IBKR vuelva a cambiar la operación', () => {
    const reemplazada = fusionarRelectura(t6Descartada(), leida({ commissionCurrency: 'USD' }), DESPUES);

    const resultado = fusionarRelectura(reemplazada, leida({ commission: 2 }), '2026-12-02T07:00:00.000Z');

    expect(resultado.status).toBe('requiereRevision');
    expect(resultado.decision).toEqual(reemplazada.decision);
  });

  it('la nota «IBKR cambió» sigue mientras siga pendiente y desaparece si queda lista', () => {
    const conNota = { ...fusionarRelectura(null, T6(), AHORA), reviewNote: 'ibkrCambio' };

    expect(fusionarRelectura(conNota, T6(), DESPUES).reviewNote).toBe('ibkrCambio');
    expect(fusionarRelectura(conNota, leida({ commissionCurrency: 'USD' }), DESPUES).reviewNote).toBeNull();
  });
});

describe('contador de pendientes — RN-8.3-J, DT-3', () => {
  it('cuenta las pendientes por cuenta de IBKR: T4 y T9 en U1234567, T6 en U7654321', () => {
    const t4 = leida({ tradeId: '4419382712', accountId: 'U1234567', commissionCurrency: 'USD', originalTradeId: '4419382711' });
    const listas = leida({ tradeId: '4419382701', accountId: 'U1234567', commissionCurrency: 'USD' });

    expect(pendientesPorCuenta([t4, T6(), T9(), listas, t6Descartada()]))
      .toEqual({ U1234567: 2, U7654321: 1 });
  });

  it('descartar resta uno, deshacer suma uno y lo demás no cambia', () => {
    expect(cambioDePendientes('requiereRevision', 'descartada')).toBe(-1);
    expect(cambioDePendientes('descartada', 'requiereRevision')).toBe(1);
    expect(cambioDePendientes('lista', 'lista')).toBe(0);
  });

  it('ajustar nunca baja de 0 y quita la cuenta que queda sin pendientes', () => {
    expect(ajustarPendientes({ U7654321: 1, U1234567: 2 }, 'U7654321', -1)).toEqual({ U1234567: 2 });
    expect(ajustarPendientes({}, 'U7654321', -1)).toEqual({});
    expect(ajustarPendientes(undefined, 'U7654321', 1)).toEqual({ U7654321: 1 });
  });
});

describe('filaDeLaBandeja — Escenario 1, RN-8.3-B (QA-01)', () => {
  it('T9 sale con su origen, sus cuentas, la operación y sus dos motivos, sin la traza', () => {
    const fila = filaDeLaBandeja(fusionarRelectura(null, T9(), AHORA), {
      connectionId: 'c1', tokenLast4: '6666', portfolioAccountId: 'P1',
    });

    expect(fila).toEqual({
      rowId: 'ibkr:c1:4419382901',
      origin: { channel: 'ibkr', connectionId: 'c1', tokenLast4: '6666' },
      accountId: 'U1234567',
      portfolioAccountId: 'P1',
      trade: {
        tradeId: '4419382901', symbol: 'AAPL', listingExchange: 'NASDAQ', tradeDate: '2026-11-21', tradeTime: '09:05:00',
        side: 'venta', quantity: 2, price: 228.1, currency: 'USD', commission: 0.9, commissionCurrency: 'EUR',
        originalTradeId: '4419382900',
      },
      status: 'requiereRevision',
      reasons: [{ code: 'anula', tradeId: '4419382900' }, { code: 'comisionEnOtraDivisa', currency: 'EUR' }],
      reviewNote: null,
      decision: null,
    });
  });

  it('una resuelta sale con su decisión, sin quién decidió ni el estado anterior', () => {
    const fila = filaDeLaBandeja(t6Descartada(), { connectionId: 'c1', tokenLast4: '6666', portfolioAccountId: 'P2' });

    expect(fila.status).toBe('descartada');
    expect(fila.decision).toEqual({
      id: 'd-1', action: 'descartar', state: 'vigente', decidedAt: AHORA, replacedAt: null,
    });
  });
});
