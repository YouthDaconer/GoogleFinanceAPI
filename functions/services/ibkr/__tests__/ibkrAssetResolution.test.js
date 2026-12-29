/**
 * HU 8.4.1 — El orden de resolución del activo y la tabla de bolsas (RN-8.4-A,
 * RN-8.4-J, RN-8.4-B). Datos de `qa.md`: memoria M0 (`VUAA` → `VUAA.L` por
 * símbolo), catálogo G0 y las operaciones A1 a A9.
 *
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/qa.md
 */

const {
  BOLSAS, sufijoDeBolsa, sufijoDeTicker, cuadraConBolsa, contradiceBolsa, candidatoDeActivo, activoDeOperacion,
} = require('../ibkrAssetResolution');

/** Memoria vacía con lo que se pase. */
const memoria = ({ porInstrumento = {}, porSimbolo = {}, instrumentos = {}, catalogo = {} } = {}) => ({
  porInstrumento: new Map(Object.entries(porInstrumento).map(([c, t]) => [c, { resolvedSymbol: t }])),
  porSimbolo: new Map(Object.entries(porSimbolo).map(([s, t]) => [s, { resolvedSymbol: t }])),
  instrumentosDelSimbolo: new Map(Object.entries(instrumentos).map(([s, c]) => [s, new Set(c)])),
  catalogo: new Map(Object.entries(catalogo).map(([s, t]) => [s, { resolvedSymbol: t }])),
});

const M0 = { porSimbolo: { VUAA: 'VUAA.L' } };
const G0 = { catalogo: { IWDA: 'IWDA.AS', VUAA: 'VUAA.L', SGLN: 'SGLD.L', '0700': '0700.HK' } };

const op = (simbolo, bolsa, conid) => ({ simbolo, bolsa, conid });
const A1 = op('VUAA', 'LSEETF', '900001001');
const A2 = op('IWDA', 'AEB', '900001002');
const A3 = op('MSFT', 'NASDAQ', '900001003');
const A4 = op('CSPX', 'LSEETF', '900001004');
const A5 = op('VUAA', 'IBIS', '900001005');
const A6 = op('ZZZQ', 'NASDAQ', '900001006');
const A7 = op('SGLN', 'LSE', '900001007');
const A9 = op('0700', 'SEHK', '900001009');

describe('tabla de bolsas — RN-8.4-J', () => {
  it('traduce cada bolsa de la historia a su sufijo, sin distinguir mayúsculas', () => {
    expect(sufijoDeBolsa('lseetf')).toBe('.L');
    expect(sufijoDeBolsa('IBIS2')).toBe('.DE');
    expect(sufijoDeBolsa('AEB')).toBe('.AS');
    expect(sufijoDeBolsa('SBF')).toBe('.PA');
    expect(sufijoDeBolsa('BVME')).toBe('.MI');
    expect(sufijoDeBolsa('SWX')).toBe('.SW');
    expect(sufijoDeBolsa('TSE')).toBe('.TO');
    expect(sufijoDeBolsa('NASDAQ')).toBe('');
    expect(Object.keys(BOLSAS)).toHaveLength(15);
  });

  it('una bolsa fuera de la tabla no tiene sufijo (SEHK, vacía)', () => {
    expect(sufijoDeBolsa('SEHK')).toBeNull();
    expect(sufijoDeBolsa(null)).toBeNull();
  });

  it('el sufijo del ticker es lo que va tras el último punto', () => {
    expect(sufijoDeTicker('VUAA.L')).toBe('.L');
    expect(sufijoDeTicker('0700.HK')).toBe('.HK');
    expect(sufijoDeTicker('BRK-B')).toBe('');
    expect(sufijoDeTicker('MSFT')).toBe('');
  });

  it('cuadra: .L con LSEETF, .AS con AEB y sin sufijo con NASDAQ; nunca con una bolsa fuera de la tabla', () => {
    expect(cuadraConBolsa('VUAA.L', 'LSEETF')).toBe(true);
    expect(cuadraConBolsa('IWDA.AS', 'AEB')).toBe(true);
    expect(cuadraConBolsa('MSFT', 'NASDAQ')).toBe(true);
    expect(cuadraConBolsa('VUAA.L', 'IBIS')).toBe(false);
    expect(cuadraConBolsa('VUAA.L', 'NASDAQ')).toBe(false);
    expect(cuadraConBolsa('0700.HK', 'SEHK')).toBe(false);
  });

  it('contradice solo una bolsa de la tabla con otro sufijo; fuera de la tabla no contradice', () => {
    expect(contradiceBolsa('VUAA.L', 'IBIS')).toBe(true);
    expect(contradiceBolsa('VUAA.L', 'LSEETF')).toBe(false);
    expect(contradiceBolsa('0700.HK', 'SEHK')).toBe(false);
  });
});

describe('candidatoDeActivo — orden de resolución (RN-8.4-A, QA-02)', () => {
  it('QA-01: A1 con M0 → VUAA.L por mi memoria por símbolo', () => {
    expect(candidatoDeActivo(A1, memoria(M0))).toEqual({ ticker: 'VUAA.L', origin: 'memoria', via: 'simbolo' });
  });

  it('QA-01 paso 3: releer A1 con su instrumento ya aprendido → por instrumento', () => {
    const m = memoria({ ...M0, porInstrumento: { 900001001: 'VUAA.L' }, instrumentos: { VUAA: ['900001001'] } });
    expect(candidatoDeActivo(A1, m)).toEqual({ ticker: 'VUAA.L', origin: 'memoria', via: 'instrumento' });
  });

  it('a) A2 IWDA en AEB, sin memoria propia → IWDA.AS del catálogo, automático', () => {
    expect(candidatoDeActivo(A2, memoria({ ...M0, ...G0 }))).toEqual({ ticker: 'IWDA.AS', origin: 'automatico', via: 'catalogo' });
  });

  it('b) A3 MSFT en NASDAQ, sin catálogo → el mismo símbolo, automático', () => {
    expect(candidatoDeActivo(A3, memoria({ ...M0, ...G0 }))).toEqual({ ticker: 'MSFT', origin: 'automatico', via: 'mismoSimbolo' });
  });

  it('c) A7 SGLN con mi SGLN → SGLN.L: gana la mía sobre SGLD.L del catálogo', () => {
    const m = memoria({ porSimbolo: { ...M0.porSimbolo, SGLN: 'SGLN.L' }, ...G0 });
    expect(candidatoDeActivo(A7, m)).toEqual({ ticker: 'SGLN.L', origin: 'memoria', via: 'simbolo' });
  });

  it('d) A4 CSPX en LSEETF sin memoria ni catálogo → sin candidato', () => {
    expect(candidatoDeActivo(A4, memoria({ ...M0, ...G0 }))).toBeNull();
  });

  it('e) A6 ZZZQ en NASDAQ → candidato ZZZQ (lo descarta la validación)', () => {
    expect(candidatoDeActivo(A6, memoria({ ...M0, ...G0 }))).toEqual({ ticker: 'ZZZQ', origin: 'automatico', via: 'mismoSimbolo' });
  });

  it('sin símbolo ni instrumento conocido → sin candidato', () => {
    expect(candidatoDeActivo(op('', 'NASDAQ', ''), memoria())).toBeNull();
  });
});

describe('candidatoDeActivo — la memoria y el catálogo solo si cuadran con la bolsa (QA-03, RN-8.4-J)', () => {
  it('a) U-LIFE sin memoria, A8 VUAA en IBIS: VUAA.L del catálogo no cuadra con IBIS → sin candidato', () => {
    expect(candidatoDeActivo(op('VUAA', 'IBIS', '900001005'), memoria(G0))).toBeNull();
  });

  it('b) M0 más el instrumento 900001001 → VUAA.L, A5 con otro Conid: el símbolo ya tiene otro instrumento', () => {
    const m = memoria({ ...M0, ...G0, porInstrumento: { 900001001: 'VUAA.L' }, instrumentos: { VUAA: ['900001001'] } });
    expect(candidatoDeActivo(A5, m)).toBeNull();
  });

  it('c) solo M0, A5 en IBIS: .L del archivo no cuadra con IBIS (Escenario 7)', () => {
    expect(candidatoDeActivo(A5, memoria({ ...M0, ...G0 }))).toBeNull();
  });

  it('d) solo M0, A1 en LSEETF → VUAA.L', () => {
    expect(candidatoDeActivo(A1, memoria({ ...M0, ...G0 }))?.ticker).toBe('VUAA.L');
  });

  it('e) A9 0700 en SEHK: SEHK no está en la tabla, el catálogo no se aplica', () => {
    expect(candidatoDeActivo(A9, memoria({ ...M0, ...G0 }))).toBeNull();
  });

  it('memoria por símbolo con una bolsa fuera de la tabla: se aplica (nada la contradice)', () => {
    const m = memoria({ porSimbolo: { '0700': '0700.HK' } });
    expect(candidatoDeActivo(A9, m)).toEqual({ ticker: '0700.HK', origin: 'memoria', via: 'simbolo' });
  });

  it('DT-7: un símbolo con un instrumento en mi memoria no consulta el catálogo', () => {
    const m = memoria({ ...G0, instrumentos: { IWDA: ['999'] } });
    expect(candidatoDeActivo(A2, m)).toBeNull();
  });

  it('DT-5: mi memoria no cuadra con NASDAQ, pero el mismo símbolo de EE. UU. sí aplica', () => {
    const m = memoria({ porSimbolo: { MSFT: 'MSFT.L' }, catalogo: { MSFT: 'MSFT' } });
    expect(candidatoDeActivo(A3, m)).toEqual({ ticker: 'MSFT', origin: 'automatico', via: 'mismoSimbolo' });
  });
});

describe('activoDeOperacion — validación del activo (RN-8.4-B, QA-05)', () => {
  const existentes = new Map([['VUAA.L', { ticker: 'VUAA.L', assetType: 'etf', currency: 'USD' }]]);

  it('el candidato que existe queda con el ticker, tipo y divisa de las fuentes de datos', () => {
    expect(activoDeOperacion({ ticker: 'vuaa.l', origin: 'memoria', via: 'simbolo' }, existentes)).toEqual({
      ticker: 'VUAA.L', origin: 'memoria', via: 'simbolo', assetType: 'etf', currency: 'USD',
    });
  });

  it('a) y b) un ticker que ya no existe → sin activo, nunca un activo inválido', () => {
    expect(activoDeOperacion({ ticker: 'IWDA.AS', origin: 'automatico', via: 'catalogo' }, existentes)).toBeNull();
  });

  it('sin candidato → sin activo', () => {
    expect(activoDeOperacion(null, existentes)).toBeNull();
  });
});
