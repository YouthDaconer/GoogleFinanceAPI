/**
 * HU 8.4.1 — Qué tickers existen en el servicio de cotizaciones (RN-8.4-B) y
 * qué pasa si no responde (DT-4). `fetch` simulado.
 *
 * @see platform-docs/stories/8.4.1-resolver-activo-memoria-ibkr/refinamiento.md (T1)
 */

const { tickersQueExisten, CotizacionesNoDisponibles, TICKERS_POR_PETICION } = require('../ibkrTickerCheck');

const respuesta = (cuerpo, status = 200) => ({ ok: status >= 200 && status < 300, status, json: async () => cuerpo });

/** Los símbolos que pidió la petición `n`. */
const pedidos = (n) => decodeURIComponent(new URL(global.fetch.mock.calls[n][0]).searchParams.get('symbols')).split(',');

beforeEach(() => {
  global.fetch = jest.fn();
});
afterEach(() => {
  delete global.fetch;
});

describe('tickersQueExisten — RN-8.4-B', () => {
  it('devuelve solo los que existen, con su tipo y divisa, en mayúsculas', async () => {
    global.fetch.mockResolvedValue(respuesta([
      { symbol: 'VUAA.L', quoteType: 'ETF', currency: 'USD' },
      { symbol: 'msft', quoteType: 'EQUITY', currency: 'USD' },
    ]));

    const existentes = await tickersQueExisten(['vuaa.l', 'MSFT', 'ZZZQ']);

    expect(existentes).toEqual(new Map([
      ['VUAA.L', { ticker: 'VUAA.L', assetType: 'etf', currency: 'USD' }],
      ['MSFT', { ticker: 'MSFT', assetType: 'stock', currency: 'USD' }],
    ]));
    expect(pedidos(0)).toEqual(['VUAA.L', 'MSFT', 'ZZZQ']);
    expect(global.fetch.mock.calls[0][1].headers).toEqual(expect.objectContaining({ Accept: 'application/json' }));
  });

  it('pide en lotes de 50, sin repetir', async () => {
    global.fetch.mockResolvedValue(respuesta([]));
    const tickers = Array.from({ length: 120 }, (_, i) => `T${i}`);

    await tickersQueExisten([...tickers, 't0', '', null]);

    expect(TICKERS_POR_PETICION).toBe(50);
    expect(global.fetch).toHaveBeenCalledTimes(3);
    expect(pedidos(0)).toHaveLength(50);
    expect(pedidos(2)).toHaveLength(20);
  });

  it('sin tickers no pregunta nada', async () => {
    await expect(tickersQueExisten([])).resolves.toEqual(new Map());
    expect(global.fetch).not.toHaveBeenCalled();
  });
});

describe('el servicio no responde — DT-4', () => {
  it.each([
    ['un 503', () => global.fetch.mockResolvedValue(respuesta({ detail: 'x' }, 503))],
    ['una respuesta sin lista', () => global.fetch.mockResolvedValue(respuesta({ quotes: [] }))],
    ['un fallo de red', () => global.fetch.mockRejectedValue(new TypeError('fetch failed'))],
  ])('%s lanza CotizacionesNoDisponibles, nunca «no existe ninguno»', async (_caso, simular) => {
    simular();

    await expect(tickersQueExisten(['VUAA.L'])).rejects.toBeInstanceOf(CotizacionesNoDisponibles);
  });
});
