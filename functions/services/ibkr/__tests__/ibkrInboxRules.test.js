/**
 * HU 8.3.1 — Reglas de la Bandeja de operaciones: huella, relectura,
 * descartar, deshacer, contador y forma de la fila.
 *
 * Datos de `qa.md` (lectura base de C1): T6 (VUAA, comisión en GBP) y T9
 * (AAPL, anula 4419382900 y comisión en EUR).
 *
 * HU 8.3.2 — Indicar la comisión en la divisa de la operación: indicar,
 * Cambiar, deshacer y relectura con la comisión indicada.
 *
 * HU 8.3.3 — Aplicar una anulación: la pareja anulada, la original oculta,
 * deshacer en pareja, la original con una decisión anterior y la relectura
 * cuando IBKR cambia una de las dos. Datos de `qa.md`: T3/T4, T7/T14, T12/T13.
 *
 * @see platform-docs/stories/8.3.1-ver-descartar-pendientes/qa.md
 * @see platform-docs/stories/8.3.2-indicar-comision-divisa/qa.md
 * @see platform-docs/stories/8.3.3-aplicar-anulacion-ibkr/qa.md
 */

const {
  ESTADOS_DE_DECISION,
  NOTAS,
  huellaDeOperacion,
  fusionarRelectura,
  descartar,
  indicarComision,
  aplicarAnulacion,
  deshacer,
  deshacerAnulacionPorIbkr,
  anulacionDeshechaPorIbkr,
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
      original: null,
      status: 'requiereRevision',
      reasons: [{ code: 'anula', tradeId: '4419382900' }, { code: 'comisionEnOtraDivisa', currency: 'EUR' }],
      reviewNote: null,
      indicatedCommission: null,
      decision: null,
    });
  });

  it('una resuelta sale con su decisión, sin quién decidió ni el estado anterior', () => {
    const fila = filaDeLaBandeja(t6Descartada(), { connectionId: 'c1', tokenLast4: '6666', portfolioAccountId: 'P2' });

    expect(fila.status).toBe('descartada');
    expect(fila.decision).toEqual({
      id: 'd-1', action: 'descartar', state: 'vigente', decidedAt: AHORA, replacedAt: null, annulment: null,
    });
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// HU 8.3.2 — Indicar la comisión en la divisa de la operación
// ─────────────────────────────────────────────────────────────────────────────

/** Una operación guardada por el worker, como la ve la acción. */
const guardar = (operacion) => fusionarRelectura(null, operacion, '2026-11-27T16:00:00.000Z');

/** Aplica el cambio de una regla al documento, como `aplicarDecision`. */
const aplicar = (operacion, resultado) => ({ ...operacion, ...resultado.documento });

/** T6 con 2.15 USD indicada por U-PRO. */
const t6Indicada = () => {
  const guardada = guardar(T6());
  return aplicar(guardada, indicarComision(guardada, { amount: 2.15, uid: 'u-pro', ahora: AHORA, id: 'd-2' }));
};

/** T9 con 0.98 USD indicada: sigue pendiente por «anula». */
const t9Indicada = () => {
  const guardada = guardar(T9());
  return aplicar(guardada, indicarComision(guardada, { amount: 0.98, uid: 'u-pro', ahora: AHORA, id: 'd-3' }));
};

describe('indicarComision — Escenario 1, RN-8.3-D, DT-1, DT-2 (QA-01)', () => {
  it('T6 con 2.15 USD queda lista, sin motivos y con una decisión que guarda lo anterior', () => {
    const guardada = guardar(T6());

    const { cambio, documento } = indicarComision(guardada, { amount: 2.15, uid: 'u-pro', ahora: AHORA, id: 'd-2' });

    expect(cambio).toBe(true);
    expect(documento).toMatchObject({
      status: 'lista',
      reasons: [],
      reviewNote: null,
      indicatedCommission: { amount: 2.15, currency: 'USD', indicatedAt: AHORA, indicatedBy: 'u-pro' },
    });
    expect(documento.decision).toEqual({
      id: 'd-2',
      action: 'indicarComision',
      state: 'vigente',
      decidedAt: AHORA,
      decidedBy: 'u-pro',
      previous: {
        status: 'requiereRevision',
        reviewNote: null,
        reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
        indicatedCommission: null,
      },
    });
  });

  it('DT-1: la comisión de IBKR (1.70 GBP) y la huella no cambian', () => {
    const indicada = t6Indicada();

    expect(indicada.commission).toBe(1.7);
    expect(indicada.commissionCurrency).toBe('GBP');
    expect(indicada.dataHash).toBe(huellaDeOperacion(T6()));
  });

  it('acepta 0 y guarda el monto sin redondear: 0.0049 queda 0.0049 (DT-5, §4.13)', () => {
    const guardada = guardar(T6());

    expect(indicarComision(guardada, { amount: 0, uid: 'u-pro', ahora: AHORA, id: 'd' }).documento
      .indicatedCommission.amount).toBe(0);
    expect(indicarComision(guardada, { amount: 0.0049, uid: 'u-pro', ahora: AHORA, id: 'd' }).documento
      .indicatedCommission.amount).toBe(0.0049);
  });

  it('no cambia nada si ya no está pendiente: lista, descartada o con la comisión ya indicada y resuelta', () => {
    expect(indicarComision(t6Indicada(), { amount: 3, uid: 'u-pro', ahora: AHORA, id: 'x' })).toEqual({ cambio: false });
    expect(indicarComision(t6Descartada(), { amount: 3, uid: 'u-pro', ahora: AHORA, id: 'x' })).toEqual({ cambio: false });
    expect(indicarComision(guardar(leida({ commissionCurrency: 'USD' })), { amount: 3, uid: 'u-pro', ahora: AHORA, id: 'x' }))
      .toEqual({ cambio: false });
  });

  it('no cambia nada en una pendiente sin el motivo de comisión: T4 solo anula', () => {
    const t4 = guardar(leida({ tradeId: '4419382712', symbol: 'MSFT', commissionCurrency: 'USD', originalTradeId: '4419382711' }));

    expect(t4.status).toBe('requiereRevision');
    expect(indicarComision(t4, { amount: 3, uid: 'u-pro', ahora: AHORA, id: 'x' })).toEqual({ cambio: false });
  });

  it('una decisión «reemplazada por IBKR» deja su sitio a la nueva y pasa a la traza', () => {
    const reemplazada = { ...guardar(T6()), decision: { id: 'd-0', action: 'descartar', state: 'reemplazadaPorIbkr' } };

    const { documento } = indicarComision(reemplazada, { amount: 2.15, uid: 'u-pro', ahora: AHORA, id: 'd-2' });

    expect(documento.decision.id).toBe('d-2');
    expect(documento.decisionLog).toEqual([{ id: 'd-0', action: 'descartar', state: 'reemplazadaPorIbkr' }]);
  });
});

describe('indicarComision con otro motivo — Escenario 5, RN-8.3.2-A, DT-3, DT-6 (QA-05)', () => {
  it('T9 con 0.98 USD sigue pendiente solo por «anula», con la comisión y sin decisión visible', () => {
    const indicada = t9Indicada();

    expect(indicada.status).toBe('requiereRevision');
    expect(indicada.reasons).toEqual([{ code: 'anula', tradeId: '4419382900' }]);
    expect(indicada.indicatedCommission).toMatchObject({ amount: 0.98, currency: 'USD' });
    expect(indicada.decision).toBeNull();
    expect(cambioDePendientes(guardar(T9()).status, indicada.status)).toBe(0);
  });

  it('Cambiar a 9.80 reemplaza el monto y deja el anterior en la traza como «cambiada»', () => {
    const { cambio, documento } = indicarComision(t9Indicada(), { amount: 9.8, uid: 'u-pro', ahora: DESPUES, id: 'd-4' });

    expect(cambio).toBe(true);
    expect(documento.indicatedCommission).toEqual({ amount: 9.8, currency: 'USD', indicatedAt: DESPUES, indicatedBy: 'u-pro' });
    expect(documento.reasons).toEqual([{ code: 'anula', tradeId: '4419382900' }]);
    expect(documento.decisionLog).toEqual([{
      action: 'indicarComision',
      state: 'cambiada',
      indicatedCommission: { amount: 0.98, currency: 'USD', indicatedAt: AHORA, indicatedBy: 'u-pro' },
      changedAt: DESPUES,
      changedBy: 'u-pro',
    }]);
  });

  it('descartar y deshacer T9 la devuelve a Pendientes con la comisión indicada', () => {
    const indicada = t9Indicada();
    const descartada = aplicar(indicada, descartar(indicada, { uid: 'u-pro', ahora: AHORA, id: 'd-5' }));
    expect(descartada.indicatedCommission.amount).toBe(0.98);

    const devuelta = aplicar(descartada, deshacer(descartada, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-5' }));

    expect(devuelta.status).toBe('requiereRevision');
    expect(devuelta.reasons).toEqual([{ code: 'anula', tradeId: '4419382900' }]);
    expect(devuelta.indicatedCommission.amount).toBe(0.98);
  });
});

describe('deshacer la comisión indicada — Escenario 3, RN-8.3-G (QA-03)', () => {
  it('T6 vuelve a Pendientes con «comisión en GBP» y sin la comisión indicada', () => {
    const indicada = t6Indicada();

    const { cambio, documento } = deshacer(indicada, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-2' });

    expect(cambio).toBe(true);
    expect(documento).toMatchObject({
      status: 'requiereRevision',
      reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
      indicatedCommission: null,
      decision: null,
    });
    expect(documento.decisionLog[documento.decisionLog.length - 1]).toMatchObject({
      id: 'd-2', action: 'indicarComision', state: 'deshecha', undoneAt: DESPUES, undoneBy: 'u-pro',
    });
    expect(cambioDePendientes(indicada.status, documento.status)).toBe(1);
  });

  it('se puede volver a indicar después de deshacer, y deshacer dos veces no tiene efecto doble', () => {
    const indicada = t6Indicada();
    const devuelta = aplicar(indicada, deshacer(indicada, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-2' }));

    expect(deshacer(devuelta, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-2' })).toEqual({ cambio: false });
    expect(indicarComision(devuelta, { amount: 2.2, uid: 'u-pro', ahora: DESPUES, id: 'd-6' }).documento.status).toBe('lista');
  });

  it('deshacer un descarte de la 8.3.1 no toca motivos ni comisión indicada (no los guardó)', () => {
    const { documento } = deshacer(t6Descartada(), { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-1' });

    expect(documento).not.toHaveProperty('reasons');
    expect(documento).not.toHaveProperty('indicatedCommission');
  });
});

describe('relectura con la comisión indicada — Escenario 4, RN-8.3-I, DT-4 (QA-04)', () => {
  it('a) IBKR pasa a 1.80 GBP: vuelve a Pendientes con «IBKR cambió» y sin la comisión indicada', () => {
    const releida = fusionarRelectura(t6Indicada(), leida({ commission: 1.8 }), DESPUES);

    expect(releida.status).toBe('requiereRevision');
    expect(releida.reasons).toEqual([{ code: 'comisionEnOtraDivisa', currency: 'GBP' }]);
    expect(releida.indicatedCommission).toBeNull();
    expect(releida.reviewNote).toBe(NOTAS.ibkrCambio);
    expect(releida.decision).toBeNull();
    expect(releida.decisionLog[releida.decisionLog.length - 1]).toMatchObject({ id: 'd-2', state: 'deshechaPorIbkr' });
  });

  it('b) IBKR pasa a 2.20 USD: queda lista con la de IBKR y la decisión «reemplazada por IBKR»', () => {
    const releida = fusionarRelectura(t6Indicada(), leida({ commission: 2.2, commissionCurrency: 'USD' }), DESPUES);

    expect(releida.status).toBe('lista');
    expect(releida.indicatedCommission).toBeNull();
    expect(releida.decision).toMatchObject({ id: 'd-2', state: ESTADOS_DE_DECISION.reemplazadaPorIbkr, replacedAt: DESPUES });
  });

  it('c) los mismos datos: sigue lista con 2.15 USD indicada y su decisión vigente', () => {
    const indicada = t6Indicada();

    const releida = fusionarRelectura(indicada, T6(), DESPUES);

    expect(releida.status).toBe('lista');
    expect(releida.reasons).toEqual([]);
    expect(releida.indicatedCommission).toEqual(indicada.indicatedCommission);
    expect(releida.decision).toEqual(indicada.decision);
  });

  it('fila de dos motivos con los mismos datos: conserva «anula» y la comisión indicada', () => {
    const indicada = t9Indicada();

    const releida = fusionarRelectura(indicada, T9(), DESPUES);

    expect(releida.reasons).toEqual([{ code: 'anula', tradeId: '4419382900' }]);
    expect(releida.indicatedCommission.amount).toBe(0.98);
    expect(releida.reviewNote).toBeNull();
  });

  it('DT-4: fila de dos motivos con otro precio: se quita la comisión indicada y lleva «IBKR cambió»', () => {
    const releida = fusionarRelectura(t9Indicada(), { ...T9(), price: 229 }, DESPUES);

    expect(releida.status).toBe('requiereRevision');
    expect(releida.reasons).toHaveLength(2);
    expect(releida.indicatedCommission).toBeNull();
    expect(releida.reviewNote).toBe(NOTAS.ibkrCambio);
  });

  it('una operación nueva se guarda sin comisión indicada', () => {
    expect(guardar(T6()).indicatedCommission).toBeNull();
  });
});

describe('filaDeLaBandeja con la comisión indicada — Escenarios 1 y 5', () => {
  it('lleva el monto y la divisa, sin quién ni cuándo', () => {
    const fila = filaDeLaBandeja(t9Indicada(), { connectionId: 'c1', tokenLast4: '6666', portfolioAccountId: 'P1' });

    expect(fila.indicatedCommission).toEqual({ amount: 0.98, currency: 'USD' });
    expect(fila.reasons).toEqual([{ code: 'anula', tradeId: '4419382900' }]);
  });

  it('una resuelta por la comisión sale con la acción indicarComision', () => {
    const fila = filaDeLaBandeja(t6Indicada(), { connectionId: 'c1', tokenLast4: '6666', portfolioAccountId: 'P2' });

    expect(fila.decision).toMatchObject({ id: 'd-2', action: 'indicarComision', state: 'vigente' });
    expect(fila.indicatedCommission).toEqual({ amount: 2.15, currency: 'USD' });
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// HU 8.3.3 — Aplicar una anulación de IBKR sobre su operación original
// ─────────────────────────────────────────────────────────────────────────────

const ID_T3 = '4419382711';
const ID_T4 = '4419382712';
const ID_T12 = '4419382960';
const ID_T13 = '4419382961';

const T3 = (cambios = {}) => leida({
  tradeId: ID_T3, accountId: 'U1234567', symbol: 'MSFT', listingExchange: 'NASDAQ', tradeDate: '2026-11-03',
  side: 'venta', quantity: 4, price: 421.05, commission: 1, commissionCurrency: 'USD', ...cambios,
});
const T4 = (cambios = {}) => leida({
  tradeId: ID_T4, accountId: 'U1234567', symbol: 'MSFT', listingExchange: 'NASDAQ', tradeDate: '2026-11-10',
  side: 'compra', quantity: 4, price: 421.05, commission: 1, commissionCurrency: 'USD', originalTradeId: ID_T3,
  ...cambios,
});
const T7 = () => leida({
  tradeId: '4419382740', accountId: 'U1234567', symbol: 'NVDA', listingExchange: 'NASDAQ', tradeDate: '2026-11-20',
  commission: 1, commissionCurrency: 'USD',
});
const T14 = () => leida({
  tradeId: '4419382970', accountId: 'U1234567', symbol: 'NVDA', listingExchange: 'NASDAQ', tradeDate: '2026-11-21',
  side: 'venta', quantity: 1, price: 181.2, commission: 1, commissionCurrency: 'EUR', originalTradeId: '4419382740',
});
const T12 = (cambios = {}) => leida({
  tradeId: ID_T12, symbol: 'VWRA', tradeDate: '2026-11-19', quantity: 5, price: 130.2, commission: 0.6,
  commissionCurrency: 'GBP', ...cambios,
});
const T13 = () => leida({
  tradeId: ID_T13, symbol: 'VWRA', tradeDate: '2026-11-20', side: 'venta', quantity: 5, price: 130.2,
  commission: 0.6, commissionCurrency: 'USD', originalTradeId: ID_T12,
});

/** Aplica la anulación como `applyAnnulment`: devuelve [anulación, original] como quedan guardadas. */
const anularPareja = (anulacion, original, id = 'd-9') => {
  const resultado = aplicarAnulacion(anulacion, original, { uid: 'u-pro', ahora: AHORA, id });
  return [aplicar(anulacion, resultado), { ...original, ...resultado.documentoPareja }];
};

/** Deshace como `undoDecision`: la misma decisión en cada una de la pareja. */
const deshacerPareja = (...operaciones) => operaciones.map((operacion) => aplicar(
  operacion,
  deshacer(operacion, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-9' }),
));

describe('aplicarAnulacion — Escenario 1, RN-8.3-E (QA-01)', () => {
  it('T4 sobre T3: las dos quedan anuladas con la decisión de la pareja y lo anterior guardado', () => {
    const t4 = guardar(T4());
    const t3 = guardar(T3());

    const { cambio, documento, documentoPareja } = aplicarAnulacion(t4, t3, { uid: 'u-pro', ahora: AHORA, id: 'd-9' });

    expect(cambio).toBe(true);
    expect(documento).toMatchObject({ status: 'anulada', reasons: [], indicatedCommission: null, reviewNote: null });
    expect(documento.decision).toEqual({
      id: 'd-9',
      action: 'aplicarAnulacion',
      state: 'vigente',
      decidedAt: AHORA,
      decidedBy: 'u-pro',
      annulment: { role: 'anulacion', pairTradeId: ID_T3 },
      previous: {
        status: 'requiereRevision', reviewNote: null, reasons: [{ code: 'anula', tradeId: ID_T3 }],
        indicatedCommission: null, decision: null,
      },
    });
    expect(documentoPareja).toMatchObject({ status: 'anulada', reasons: [] });
    expect(documentoPareja.decision).toMatchObject({
      id: 'd-9', action: 'aplicarAnulacion', state: 'vigente',
      annulment: { role: 'original', pairTradeId: ID_T4 },
      previous: { status: 'lista', reasons: [], decision: null },
    });
  });

  it('T3 estaba lista: su decisión queda oculta (DT-2) y el contador baja solo por T4', () => {
    const t4 = guardar(T4());
    const t3 = guardar(T3());
    const [anulacion, original] = anularPareja(t4, t3);

    expect(original.decision.hidden).toBe(true);
    expect(anulacion.decision.hidden).toBeUndefined();
    expect(cambioDePendientes(t4.status, anulacion.status)).toBe(-1);
    expect(cambioDePendientes(t3.status, original.status)).toBe(0);
  });

  it('repetirla sobre la pareja ya anulada no tiene efecto (DT-6)', () => {
    const [anulacion, original] = anularPareja(guardar(T4()), guardar(T3()));

    expect(aplicarAnulacion(anulacion, original, { uid: 'u-pro', ahora: DESPUES, id: 'd-10' })).toEqual({ cambio: false });
  });

  it('sin la original, con otra operación o sin el motivo «anula», no cambia nada', () => {
    const params = { uid: 'u-pro', ahora: AHORA, id: 'd-9' };

    expect(aplicarAnulacion(guardar(T4()), null, params)).toEqual({ cambio: false });
    expect(aplicarAnulacion(guardar(T4()), guardar(T6()), params)).toEqual({ cambio: false });
    expect(aplicarAnulacion(guardar(T6()), guardar(T3()), params)).toEqual({ cambio: false });
  });

  it('una original ya anulada por otra anulación no se vuelve a anular', () => {
    const [, original] = anularPareja(guardar(T4()), guardar(T3()));
    const otra = guardar(T4({ tradeId: '4419382799' }));

    expect(aplicarAnulacion(otra, original, { uid: 'u-pro', ahora: DESPUES, id: 'd-10' })).toEqual({ cambio: false });
  });
});

describe('aplicarAnulacion — Escenarios 3 y 4, RN-8.3.3-A (QA-03)', () => {
  it('a) T13 sobre T12 pendiente: salen las dos, sin motivos, y la original no queda oculta', () => {
    const t13 = guardar(T13());
    const t12 = guardar(T12());
    const [anulacion, original] = anularPareja(t13, t12);

    expect([anulacion.reasons, original.reasons]).toEqual([[], []]);
    expect(original.decision.hidden).toBeUndefined();
    expect(original.decision.previous.reasons).toEqual([{ code: 'comisionEnOtraDivisa', currency: 'GBP' }]);
    expect(cambioDePendientes(t13.status, anulacion.status) + cambioDePendientes(t12.status, original.status)).toBe(-2);
  });

  it('b) T14 con dos motivos sobre T7 lista: sale sin pedir la comisión y guarda sus dos motivos', () => {
    const [anulacion, original] = anularPareja(guardar(T14()), guardar(T7()));

    expect(anulacion).toMatchObject({ status: 'anulada', reasons: [] });
    expect(anulacion.decision.previous.reasons).toEqual([
      { code: 'anula', tradeId: '4419382740' }, { code: 'comisionEnOtraDivisa', currency: 'EUR' },
    ]);
    expect(original.decision.hidden).toBe(true);
  });
});

describe('deshacer en pareja — Escenario 5, RN-8.3.3-B (QA-04)', () => {
  it('a) T4 vuelve a requerir revisión con «anula» y T3 a lista, sin decisión', () => {
    const [anulacion, original] = anularPareja(guardar(T4()), guardar(T3()));

    const [t4, t3] = deshacerPareja(anulacion, original);

    expect(t4).toMatchObject({ status: 'requiereRevision', reasons: [{ code: 'anula', tradeId: ID_T3 }], decision: null });
    expect(t3).toMatchObject({ status: 'lista', reasons: [], decision: null });
    expect(t4.decisionLog[t4.decisionLog.length - 1]).toMatchObject({ id: 'd-9', state: 'deshecha', undoneBy: 'u-pro' });
    expect(t3.decisionLog[t3.decisionLog.length - 1]).toMatchObject({ id: 'd-9', state: 'deshecha' });
  });

  it('c) desde la original T12: T12 vuelve con «comisión en GBP» y T13 con «anula»; repetirlo no hace nada', () => {
    const [anulacion, original] = anularPareja(guardar(T13()), guardar(T12()));

    const [t12, t13] = deshacerPareja(original, anulacion);

    expect(t12).toMatchObject({ status: 'requiereRevision', reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }] });
    expect(t13).toMatchObject({ status: 'requiereRevision', reasons: [{ code: 'anula', tradeId: ID_T12 }] });
    expect(deshacer(t12, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-9' })).toEqual({ cambio: false });
  });
});

describe('la original ya tenía una decisión — Escenario 7, RN-8.3-E (QA-06)', () => {
  it('a) T12 descartada: la anulación la reemplaza y deshacer la devuelve descartada, con su decisión', () => {
    const t12 = guardar(T12());
    const descartada = aplicar(t12, descartar(t12, { uid: 'u-pro', ahora: AHORA, id: 'd-1' }));
    const [anulacion, original] = anularPareja(guardar(T13()), descartada);

    expect(original.decision).toMatchObject({ id: 'd-9', annulment: { role: 'original', pairTradeId: ID_T13 } });
    expect(original.decision.hidden).toBeUndefined();
    expect(original.decision.previous.decision).toMatchObject({ id: 'd-1', action: 'descartar', state: 'vigente' });

    const [t12Despues] = deshacerPareja(original, anulacion);
    expect(t12Despues.status).toBe('descartada');
    expect(t12Despues.decision).toEqual(descartada.decision);
  });

  it('b) T12 lista con 0.75 USD indicada: anulada sin la comisión; deshacer la devuelve lista con 0.75', () => {
    const t12 = guardar(T12());
    const indicada = aplicar(t12, indicarComision(t12, { amount: 0.75, uid: 'u-pro', ahora: AHORA, id: 'd-2' }));
    const [anulacion, original] = anularPareja(guardar(T13()), indicada);

    expect(original).toMatchObject({ status: 'anulada', indicatedCommission: null });

    const [t12Despues] = deshacerPareja(original, anulacion);
    expect(t12Despues).toMatchObject({ status: 'lista', reasons: [], indicatedCommission: { amount: 0.75, currency: 'USD' } });
    expect(t12Despues.decision).toMatchObject({ id: 'd-2', action: 'indicarComision', state: 'vigente' });
  });
});

describe('relectura de una anulación aplicada — Escenario 6, RN-8.3.3-B, DT-3 (QA-05)', () => {
  const pareja = () => anularPareja(guardar(T4()), guardar(T3()));

  it('a) cambia T4 (1.10 USD): T4 vuelve con «anula» e «IBKR cambió»; T3 se deshace después y queda lista', () => {
    const [anulacion, original] = pareja();

    const t4 = fusionarRelectura(anulacion, T4({ commission: 1.1 }), DESPUES);
    const t3 = deshacerAnulacionPorIbkr(original, DESPUES);

    expect(t4).toMatchObject({
      status: 'requiereRevision', reasons: [{ code: 'anula', tradeId: ID_T3 }], reviewNote: NOTAS.ibkrCambio,
      decision: null, commission: 1.1,
    });
    expect(t4.decisionLog[t4.decisionLog.length - 1]).toMatchObject({ id: 'd-9', state: 'deshechaPorIbkr', endedAt: DESPUES });
    expect(anulacionDeshechaPorIbkr(anulacion, t4)).toEqual({ tradeId: ID_T3, decisionId: 'd-9' });
    expect(t3).toMatchObject({ status: 'lista', reasons: [], decision: null, reviewNote: null });
  });

  it('b) cambia T3 (1.00 GBP): T3 pide la comisión sin nota; T4 vuelve con «IBKR cambió»', () => {
    const [anulacion, original] = pareja();

    const t3 = fusionarRelectura(original, T3({ commissionCurrency: 'GBP' }), DESPUES);
    const t4 = deshacerAnulacionPorIbkr(anulacion, DESPUES);

    expect(t3).toMatchObject({
      status: 'requiereRevision', reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }], reviewNote: null,
    });
    expect(anulacionDeshechaPorIbkr(original, t3)).toEqual({ tradeId: ID_T4, decisionId: 'd-9' });
    expect(t4).toMatchObject({ status: 'requiereRevision', reviewNote: NOTAS.ibkrCambio, decision: null });
  });

  it('c) cambia T4 (1.00 EUR): T4 vuelve con «anula», «comisión en EUR» e «IBKR cambió»', () => {
    const [anulacion] = pareja();

    const t4 = fusionarRelectura(anulacion, T4({ commissionCurrency: 'EUR' }), DESPUES);

    expect(t4.reasons).toEqual([{ code: 'anula', tradeId: ID_T3 }, { code: 'comisionEnOtraDivisa', currency: 'EUR' }]);
    expect(t4.reviewNote).toBe(NOTAS.ibkrCambio);
  });

  it('d) los mismos datos: las dos siguen anuladas con la decisión vigente', () => {
    const [anulacion, original] = pareja();

    const t4 = fusionarRelectura(anulacion, T4(), DESPUES);
    const t3 = fusionarRelectura(original, T3(), DESPUES);

    expect(t4).toMatchObject({ status: 'anulada', reasons: [], decision: anulacion.decision });
    expect(t3).toMatchObject({ status: 'anulada', reasons: [], decision: original.decision });
    expect(anulacionDeshechaPorIbkr(anulacion, t4)).toBeNull();
  });

  it('la original descartada que IBKR cambia y sigue pendiente pierde también su descarte, con «IBKR cambió» (RN-8.3-I)', () => {
    const t12 = guardar(T12());
    const descartada = aplicar(t12, descartar(t12, { uid: 'u-pro', ahora: AHORA, id: 'd-1' }));
    const [, original] = anularPareja(guardar(T13()), descartada);

    const despues = fusionarRelectura(original, T12({ commission: 0.7 }), DESPUES);

    expect(despues).toMatchObject({ status: 'requiereRevision', decision: null, reviewNote: NOTAS.ibkrCambio });
    expect(despues.decisionLog.map((entrada) => [entrada.id, entrada.state])).toEqual([
      ['d-9', 'deshechaPorIbkr'], ['d-1', 'deshechaPorIbkr'],
    ]);
  });
});

describe('filaDeLaBandeja con anulación — Escenarios 1, 2 y 3', () => {
  const contexto = { connectionId: 'c1', tokenLast4: '6666', portfolioAccountId: 'P1' };

  it('la pendiente T4 lleva su original T3 resumida', () => {
    const fila = filaDeLaBandeja(guardar(T4()), { ...contexto, original: guardar(T3()) });

    expect(fila.original).toEqual({
      tradeId: ID_T3, symbol: 'MSFT', listingExchange: 'NASDAQ', tradeDate: '2026-11-03', tradeTime: '09:05:00',
      side: 'venta', quantity: 4, price: 421.05, currency: 'USD', commission: 1, commissionCurrency: 'USD',
      originalTradeId: null,
    });
  });

  it('en Resueltas, cada una dice con quién se anuló, sin lo anterior ni si está oculta', () => {
    const [anulacion, original] = anularPareja(guardar(T13()), guardar(T12()));

    expect(filaDeLaBandeja(anulacion, contexto).decision).toEqual({
      id: 'd-9', action: 'aplicarAnulacion', state: 'vigente', decidedAt: AHORA, replacedAt: null,
      annulment: { role: 'anulacion', pairTradeId: ID_T12 },
    });
    expect(filaDeLaBandeja(original, contexto).decision.annulment).toEqual({ role: 'original', pairTradeId: ID_T13 });
  });
});

// ---------------------------------------------------------------------------
// HU 8.4.1 — El activo sigue a la memoria; lo decidido se respeta (RN-8.4-G, DT-3)
// Datos de su `qa.md`: A4 (CSPX en LSEETF, sin equivalencia) y A2 (IWDA en AEB,
// resuelta por el catálogo).
// @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/qa.md
// ---------------------------------------------------------------------------

describe('relectura y deshacer con el activo — HU 8.4.1 (QA-06, QA-07, QA-08)', () => {
  const CSPX_L = (origin = 'memoria') => ({ ticker: 'CSPX.L', origin, via: origin === 'memoria' ? 'simbolo' : 'catalogo', assetType: 'etf', currency: 'USD' });
  const IWDA_AS = { ticker: 'IWDA.AS', origin: 'automatico', via: 'catalogo', assetType: 'etf', currency: 'EUR' };
  const MOTIVO_CSPX = { code: 'activoSinEquivalencia', symbol: 'CSPX', listingExchange: 'LSEETF' };
  const A4 = (asset) => leida({
    tradeId: '4419383204', symbol: 'CSPX', commission: 0.5, commissionCurrency: 'USD', asset,
  });
  const A2 = (asset) => leida({
    tradeId: '4419383202', accountId: 'U1234567', symbol: 'IWDA', listingExchange: 'AEB', currency: 'EUR',
    commission: 1, commissionCurrency: 'EUR', asset,
  });
  const primeraLectura = (operacion) => fusionarRelectura(null, operacion, '2026-11-27T16:00:00.000Z');

  it('A4 sin activo queda pendiente con «activo sin equivalencia: CSPX (LSEETF)» (QA-04)', () => {
    expect(primeraLectura(A4(null))).toMatchObject({ status: 'requiereRevision', reasons: [MOTIVO_CSPX], decision: null });
  });

  it.each([
    ['a) archivo', 'memoria'],
    ['b) catálogo', 'automatico'],
  ])('QA-06 %s: al releer con CSPX.L sale de Pendientes sola, lista y sin decisión en Resueltas', (_fila, origen) => {
    const releida = fusionarRelectura(primeraLectura(A4(null)), A4(CSPX_L(origen)), DESPUES);

    expect(releida).toMatchObject({ status: 'lista', reasons: [], asset: { ticker: 'CSPX.L', origin: origen }, decision: null });
    expect(releida.decisionLog).toEqual([]);
    expect(cambioDePendientes('requiereRevision', releida.status)).toBe(-1);
  });

  it('QA-07: retirar IWDA.AS del catálogo devuelve A2 a Pendientes con «activo sin equivalencia»', () => {
    const releida = fusionarRelectura(primeraLectura(A2(IWDA_AS)), A2(null), DESPUES);

    expect(releida).toMatchObject({
      status: 'requiereRevision', asset: null, decision: null,
      reasons: [{ code: 'activoSinEquivalencia', symbol: 'IWDA', listingExchange: 'AEB' }],
    });
  });

  it('la huella no cambia con el activo: no es un dato de IBKR', () => {
    expect(huellaDeOperacion(A4(null))).toBe(huellaDeOperacion(A4(CSPX_L())));
  });

  describe('QA-08: una operación descartada sigue descartada aunque la memoria aprenda', () => {
    const descartadaYReleida = () => {
      const guardada = primeraLectura(A4(null));
      const { documento } = descartar(guardada, { uid: 'u-pro', ahora: AHORA, id: 'd-a4' });
      return fusionarRelectura({ ...guardada, ...documento }, A4(CSPX_L()), DESPUES);
    };

    it('al releer con CSPX.L sigue descartada, con su decisión vigente', () => {
      expect(descartadaYReleida()).toMatchObject({
        status: 'descartada', reasons: [], asset: { ticker: 'CSPX.L' }, decision: { id: 'd-a4', state: 'vigente' },
      });
    });

    it('al deshacer el descarte queda lista en CSPX.L', () => {
      const releida = descartadaYReleida();
      const { cambio, documento } = deshacer(releida, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-a4' });

      expect(cambio).toBe(true);
      expect({ ...releida, ...documento }).toMatchObject({ status: 'lista', reasons: [], reviewNote: null, decision: null });
    });

    it('si la memoria no aprendió nada, deshacer la devuelve a Pendientes con su motivo', () => {
      const guardada = primeraLectura(A4(null));
      const { documento: descartada } = descartar(guardada, { uid: 'u-pro', ahora: AHORA, id: 'd-a4' });
      const { documento } = deshacer({ ...guardada, ...descartada }, { uid: 'u-pro', ahora: DESPUES, decisionId: 'd-a4' });

      expect(documento).toMatchObject({ status: 'requiereRevision', reasons: [MOTIVO_CSPX] });
    });
  });

  it('DT-3: una comisión indicada vigente que pierde el activo vuelve a Pendientes con la comisión indicada', () => {
    const conActivo = leida({ asset: CSPX_L(), symbol: 'CSPX' }); // comisión 1.70 GBP
    const guardada = primeraLectura(conActivo);
    const { documento } = indicarComision(guardada, { amount: 2.15, uid: 'u-pro', ahora: AHORA, id: 'd-c' });
    const indicada = { ...guardada, ...documento };
    expect(indicada).toMatchObject({ status: 'lista', decision: { id: 'd-c', state: 'vigente' } });

    const releida = fusionarRelectura(indicada, leida({ asset: null, symbol: 'CSPX' }), DESPUES);

    expect(releida).toMatchObject({
      status: 'requiereRevision', reasons: [MOTIVO_CSPX], decision: null,
      indicatedCommission: { amount: 2.15, currency: 'USD' },
    });
    expect(releida.decisionLog).toEqual([expect.objectContaining({ id: 'd-c', state: ESTADOS_DE_DECISION.deshechaSinActivo })]);
  });

  it('una anulada no cambia aunque cambie el activo', () => {
    const anulacion = leida({ tradeId: '4419383301', symbol: 'CSPX', commissionCurrency: 'USD', originalTradeId: '4419383204', asset: null });
    const original = primeraLectura(A4(null));
    const { documento } = aplicarAnulacion(primeraLectura(anulacion), original, { uid: 'u-pro', ahora: AHORA, id: 'd-an' });
    const anulada = { ...primeraLectura(anulacion), ...documento };

    const releida = fusionarRelectura(anulada, { ...anulacion, asset: CSPX_L() }, DESPUES);

    expect(releida).toMatchObject({ status: 'anulada', reasons: [], decision: { id: 'd-an', state: 'vigente' } });
  });
});
