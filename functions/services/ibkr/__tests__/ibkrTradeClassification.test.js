/**
 * HU 8.2.2 — Clasificación de una operación leída en lista, requiere revisión
 * o no compatible, con sus motivos (RN-8.2-F, RN-8.2.2-A).
 *
 * @see platform-docs/stories/8.2.2-operaciones-no-utilizables-ibkr/qa.md (QA-02, QA-03)
 */

const {
  ESTADOS, clasificarOperacion, clasificacionDe, conMotivoDeActivo, esCompatible,
} = require('../ibkrTradeClassification');

/** Una operación en el formato único, comprada en USD con comisión en USD. */
const operacion = (extra = {}) => ({
  tradeId: '4419382801',
  accountId: 'U1234567',
  assetClass: 'STK',
  currency: 'USD',
  commission: 1,
  commissionCurrency: 'USD',
  originalTradeId: null,
  ...extra,
});

describe('clasificarOperacion — lo que no es acción ni ETF (HU 8.2.2 Escenario 2, QA-02)', () => {
  it.each([
    ['4419382801', 'SPY (ETF)', 'STK'],
    ['4419382802', 'AAPL (acción)', 'STK'],
  ])('%s %s es «lista», sin motivos', (tradeId, _simbolo, assetClass) => {
    expect(clasificarOperacion(operacion({ tradeId, assetClass }))).toEqual({ status: 'lista', reasons: [] });
  });

  it.each([
    ['4419382803', 'OPT'],
    ['4419382804', 'FUT'],
    ['4419382805', 'CASH'],
    ['4419382806', 'BOND'],
    ['4419382807', 'WAR'],
  ])('%s con Asset Class %s es «no compatible» con el tipo de activo como motivo', (tradeId, assetClass) => {
    expect(clasificarOperacion(operacion({ tradeId, assetClass }))).toEqual({
      status: 'noCompatible',
      reasons: [{ code: 'tipoDeActivo', assetClass }],
    });
  });

  it('un tipo de activo vacío es «no compatible» con el tipo desconocido (DT-5)', () => {
    expect(clasificarOperacion(operacion({ assetClass: null }))).toEqual({
      status: 'noCompatible',
      reasons: [{ code: 'tipoDeActivo', assetClass: null }],
    });
  });

  it('el tipo se compara sin espacios ni mayúsculas: « stk » es una acción', () => {
    expect(clasificarOperacion(operacion({ assetClass: ' stk ' })).status).toBe('lista');
  });
});

describe('clasificarOperacion — lo que necesita una decisión (Escenarios 3 y 6, QA-03)', () => {
  it('4419382712 (T4), anulación de 4419382711: «requiere revisión», anula la operación 4419382711', () => {
    expect(clasificarOperacion(operacion({ tradeId: '4419382712', originalTradeId: '4419382711' }))).toEqual({
      status: 'requiereRevision',
      reasons: [{ code: 'anula', tradeId: '4419382711' }],
    });
  });

  it('4419382730 (T6), operación en USD con comisión en GBP: «requiere revisión», comisión en GBP', () => {
    expect(clasificarOperacion(operacion({ tradeId: '4419382730', commission: 1.7, commissionCurrency: 'GBP' }))).toEqual({
      status: 'requiereRevision',
      reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
    });
  });

  it('4419382901, anulación con comisión en EUR: los dos motivos, en ese orden', () => {
    const resultado = clasificarOperacion(operacion({
      tradeId: '4419382901', originalTradeId: '4419382900', commissionCurrency: 'EUR',
    }));

    expect(resultado).toEqual({
      status: 'requiereRevision',
      reasons: [{ code: 'anula', tradeId: '4419382900' }, { code: 'comisionEnOtraDivisa', currency: 'EUR' }],
    });
  });

  it('4419382902, opción que anula 4419382720: «no compatible» prevalece, con un solo motivo (RN-8.2.2-A)', () => {
    expect(clasificarOperacion(operacion({
      tradeId: '4419382902', assetClass: 'OPT', originalTradeId: '4419382720', commissionCurrency: 'EUR',
    }))).toEqual({ status: 'noCompatible', reasons: [{ code: 'tipoDeActivo', assetClass: 'OPT' }] });
  });

  it('4419382903, comisión 0 con la divisa vacía: «lista» (RN-8.2.2-A, PO 2026-11-27)', () => {
    expect(clasificarOperacion(operacion({ tradeId: '4419382903', commission: 0, commissionCurrency: '' })))
      .toEqual({ status: 'lista', reasons: [] });
  });

  it('comisión 0 cobrada en otra divisa: «lista», no hay nada que convertir (DT-4)', () => {
    expect(clasificarOperacion(operacion({ commission: 0, commissionCurrency: 'EUR' })).status).toBe('lista');
  });

  it('comisión sin dato (null) en otra divisa: «lista» (DT-4)', () => {
    expect(clasificarOperacion(operacion({ commission: null, commissionCurrency: 'EUR' })).status).toBe('lista');
  });

  it('comisión de 0,0001 en EUR sí es otra divisa: no se redondea (§4.13)', () => {
    expect(clasificarOperacion(operacion({ commission: 0.0001, commissionCurrency: 'EUR' })).reasons)
      .toEqual([{ code: 'comisionEnOtraDivisa', currency: 'EUR' }]);
  });

  it('la divisa de la comisión se compara sin mayúsculas: «usd» es la misma que USD', () => {
    expect(clasificarOperacion(operacion({ commissionCurrency: 'usd' })).status).toBe('lista');
  });

  it('una anulación con el Trade ID original numérico lo guarda como texto', () => {
    expect(clasificarOperacion(operacion({ originalTradeId: 4419382711 })).reasons)
      .toEqual([{ code: 'anula', tradeId: '4419382711' }]);
  });
});

describe('clasificacionDe — la guardada o la calculada (DT-1)', () => {
  it('usa el estado guardado con la operación', () => {
    const guardada = operacion({ status: 'requiereRevision', reasons: [{ code: 'anula', tradeId: '1' }] });

    expect(clasificacionDe(guardada)).toEqual({ status: 'requiereRevision', reasons: [{ code: 'anula', tradeId: '1' }] });
  });

  it('una operación leída antes de la HU 8.2.2, sin estado, se clasifica al vuelo', () => {
    expect(clasificacionDe(operacion({ commissionCurrency: 'GBP' }))).toEqual({
      status: 'requiereRevision',
      reasons: [{ code: 'comisionEnOtraDivisa', currency: 'GBP' }],
    });
  });

  it('un estado guardado que no es uno de los tres se recalcula', () => {
    expect(clasificacionDe(operacion({ status: 'otro', reasons: [] })).status).toBe(ESTADOS.lista);
  });
});

// ---------------------------------------------------------------------------
// HU 8.4.1 — «Activo sin equivalencia» y «lista» exige activo (RN-8.4.1-A)
// @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/qa.md (QA-04)
// ---------------------------------------------------------------------------

const VUAA_L = { ticker: 'VUAA.L', origin: 'memoria', via: 'simbolo', assetType: 'etf', currency: 'USD' };
const MOTIVO_CSPX = { code: 'activoSinEquivalencia', symbol: 'CSPX', listingExchange: 'LSEETF' };
const cspx = (extra = {}) => operacion({ symbol: 'CSPX', listingExchange: 'LSEETF', asset: null, ...extra });

describe('clasificarOperacion — el activo en Portastock (HU 8.4.1, RN-8.4.1-A)', () => {
  it('A4 sin activo es «requiere revisión» con «activo sin equivalencia: CSPX (LSEETF)»', () => {
    expect(clasificarOperacion(cspx())).toEqual({ status: 'requiereRevision', reasons: [MOTIVO_CSPX] });
  });

  it('con activo resuelto queda «lista»', () => {
    expect(clasificarOperacion(operacion({ asset: VUAA_L }))).toEqual({ status: 'lista', reasons: [] });
  });

  it('el motivo se suma a los demás (comisión en otra divisa)', () => {
    expect(clasificarOperacion(cspx({ commissionCurrency: 'GBP' })).reasons).toEqual([
      { code: 'comisionEnOtraDivisa', currency: 'GBP' }, MOTIVO_CSPX,
    ]);
  });

  it('DT-1: una operación leída antes de la HU (sin `asset`) no suma el motivo', () => {
    expect(clasificarOperacion(operacion())).toEqual({ status: 'lista', reasons: [] });
  });

  it('una opción no compatible no lleva el motivo del activo', () => {
    expect(clasificarOperacion(operacion({ assetClass: 'OPT', asset: null }))).toEqual({
      status: 'noCompatible', reasons: [{ code: 'tipoDeActivo', assetClass: 'OPT' }],
    });
    expect(esCompatible({ assetClass: ' stk ' })).toBe(true);
  });
});

describe('conMotivoDeActivo — solo se reajusta el motivo del activo (HU 8.4.1, DT-3)', () => {
  it('requiere revisión solo por el activo y ya resuelto → lista', () => {
    expect(conMotivoDeActivo({ status: 'requiereRevision', reasons: [MOTIVO_CSPX] }, cspx({ asset: VUAA_L })))
      .toEqual({ status: 'lista', reasons: [] });
  });

  it('lista que pierde el activo → requiere revisión con el motivo', () => {
    expect(conMotivoDeActivo({ status: 'lista', reasons: [] }, cspx())).toEqual({ status: 'requiereRevision', reasons: [MOTIVO_CSPX] });
  });

  it('descartada sigue descartada, con el motivo al día', () => {
    expect(conMotivoDeActivo({ status: 'descartada', reasons: [MOTIVO_CSPX] }, cspx({ asset: VUAA_L })))
      .toEqual({ status: 'descartada', reasons: [] });
  });

  it('con otro motivo pendiente sigue en revisión sin el del activo', () => {
    const anula = { code: 'anula', tradeId: '1' };
    expect(conMotivoDeActivo({ status: 'requiereRevision', reasons: [anula, MOTIVO_CSPX] }, cspx({ asset: VUAA_L })))
      .toEqual({ status: 'requiereRevision', reasons: [anula] });
  });

  it('anulada, no compatible y las leídas antes de la HU no cambian', () => {
    expect(conMotivoDeActivo({ status: 'anulada', reasons: [] }, cspx())).toEqual({ status: 'anulada', reasons: [] });
    expect(conMotivoDeActivo({ status: 'lista', reasons: [] }, operacion())).toEqual({ status: 'lista', reasons: [] });
    expect(conMotivoDeActivo({ status: 'noCompatible', reasons: [] }, cspx({ assetClass: 'OPT' })))
      .toEqual({ status: 'noCompatible', reasons: [] });
  });
});
