/**
 * HU 8.1 / DT-7 — Vías de salida hacia IBKR.
 *
 * IBKR rechaza (403) las peticiones que salen de Cloud Run, así que en
 * producción las hace el relevo de la API de AWS. Se comprueba que el relevo
 * recibe lo justo (acción, token en el cuerpo, consulta), que sus respuestas
 * se traducen a `{estado, texto}` o a un detalle seguro, y que ningún detalle
 * lleva el token (RN-8.1-F).
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/refinamiento.md (DT-7)
 */

const {
  transporteRelevo,
  transporteDirecto,
  transportePorDefecto,
  urlDelRelevo,
} = require('../ibkrFlexTransport');
const { obtenerInforme } = require('../ibkrFlexClient');

const TOKEN = '100000000000000000006666';
const URL_RELEVO = 'https://api.ejemplo.test/v2/ibkr/flex';
const EXITO = '<FlexStatementResponse><Status>Success</Status><ReferenceCode>5551234</ReferenceCode></FlexStatementResponse>';
const INFORME = '<FlexQueryResponse queryName="q" type="AF"><FlexStatements count="1"><FlexStatement accountId="U1234567"><Trades /></FlexStatement></FlexStatements></FlexQueryResponse>';

const json = (datos, { ok = true, status = 200 } = {}) => ({ ok, status, json: async () => datos });

function relevoCon(responder) {
  const peticiones = [];
  const fetchImpl = jest.fn(async (url, opciones) => {
    peticiones.push({ url, opciones, cuerpo: JSON.parse(opciones.body) });
    return responder(JSON.parse(opciones.body));
  });
  const transporte = transporteRelevo({
    fetchImpl,
    url: URL_RELEVO,
    cabeceras: () => ({ 'Content-Type': 'application/json', 'x-service-token': 'servicio' }),
  });
  return { transporte, peticiones, fetchImpl };
}

describe('transporteRelevo — petición', () => {
  it('hace POST al relevo con el token de servicio y el token de IBKR en el cuerpo, no en la URL', async () => {
    const { transporte, peticiones } = relevoCon(() => json({ estado: 200, cuerpo: EXITO }));

    const resultado = await transporte('SendRequest', { t: TOKEN, q: '900001', v: '3' });

    expect(resultado).toEqual({ estado: 200, texto: EXITO });
    expect(peticiones).toHaveLength(1);
    const [{ url, opciones, cuerpo }] = peticiones;
    expect(url).toBe(URL_RELEVO);
    expect(url).not.toContain(TOKEN);
    expect(opciones.method).toBe('POST');
    expect(opciones.headers['x-service-token']).toBe('servicio');
    expect(cuerpo).toEqual({ accion: 'SendRequest', token: TOKEN, q: '900001' });
  });

  it('HU 8.2.3: el periodo fd/td de SendRequest viaja en el cuerpo, y sin periodo no se envía', async () => {
    const { transporte, peticiones } = relevoCon(() => json({ estado: 200, cuerpo: EXITO }));

    await transporte('SendRequest', { t: TOKEN, q: '900001', v: '3', fd: '20220101', td: '20221231' });
    await transporte('GetStatement', { t: TOKEN, q: '5551234', v: '3' });

    expect(peticiones[0].cuerpo).toEqual({ accion: 'SendRequest', token: TOKEN, q: '900001', fd: '20220101', td: '20221231' });
    expect(peticiones[1].cuerpo).toEqual({ accion: 'GetStatement', token: TOKEN, q: '5551234' });
  });

  it('la dirección del relevo es la API sin el /v1 de las rutas de mercado', () => {
    expect(urlDelRelevo()).toMatch(/^https:\/\/[^/]+\/v2\/ibkr\/flex$/);
  });
});

describe('transporteRelevo — respuestas', () => {
  const casos = [
    ['IBKR respondió 403 (su CDN)', json({ estado: 403, cuerpo: '<html>Access Denied</html>' }), 'http:403'],
    ['el relevo no pudo hablar con IBKR', json({ error: 'red:ClientConnectorError' }), 'relevo:red:ClientConnectorError'],
    ['el relevo rechaza el token de servicio', json({}, { ok: false, status: 401 }), 'relevo:http:401'],
    ['el relevo no admite la petición', json({ error: 'peticionInvalida' }, { ok: false, status: 400 }), 'relevo:http:400'],
    ['el relevo responde algo que no es JSON', { ok: true, status: 200, json: async () => { throw new SyntaxError('x'); } }, 'relevo:respuestaIrreconocible'],
    ['el relevo responde un JSON sin estado', json({ cuerpo: EXITO }), 'relevo:respuestaIrreconocible'],
    ['un error del relevo con forma desconocida', json({ error: `red:${TOKEN}?x` }), 'relevo:respuestaIrreconocible'],
  ];

  it.each(casos)('%s → detalle %s', async (_caso, respuesta, detalle) => {
    const { transporte } = relevoCon(() => respuesta);
    const resultado = await transporte('SendRequest', { t: TOKEN, q: '900001', v: '3' });
    expect(resultado).toEqual({ detalle });
    expect(resultado.detalle).not.toContain(TOKEN);
  });

  it('un fallo de red hacia el relevo es solo su código, sin el mensaje', async () => {
    const error = new TypeError(`fetch failed ${URL_RELEVO} ${TOKEN}`);
    error.cause = { code: 'ECONNRESET' };
    const { transporte } = relevoCon(() => { throw error; });

    const resultado = await transporte('GetStatement', { t: TOKEN, q: '5551234', v: '3' });

    expect(resultado).toEqual({ detalle: 'relevo:red:ECONNRESET' });
  });
});

describe('obtenerInforme por el relevo', () => {
  it('completa SendRequest y GetStatement a través del relevo', async () => {
    const { transporte, peticiones } = relevoCon(({ accion }) => json({
      estado: 200,
      cuerpo: accion === 'SendRequest' ? EXITO : INFORME,
    }));

    const resultado = await obtenerInforme({
      token: TOKEN,
      queryId: '900001',
      reservar: async () => true,
      transporte,
      esperar: async () => {},
    });

    expect(resultado).toEqual({ formato: 'xml', contenido: INFORME });
    expect(peticiones.map((p) => p.cuerpo)).toEqual([
      { accion: 'SendRequest', token: TOKEN, q: '900001' },
      { accion: 'GetStatement', token: TOKEN, q: '5551234' },
    ]);
  });

  it('un 403 de IBKR a través del relevo es «IBKR no disponible» con detalle http:403', async () => {
    const { transporte } = relevoCon(() => json({ estado: 403, cuerpo: 'Access Denied' }));

    const error = await obtenerInforme({
      token: TOKEN,
      queryId: '900001',
      reservar: async () => true,
      transporte,
    }).catch((e) => e);

    expect(error.causa).toBe('ibkrNoDisponible');
    expect(error.detalle).toBe('http:403');
    expect(error.message).not.toContain(TOKEN);
  });
});

describe('transportePorDefecto', () => {
  const original = process.env.IBKR_FLEX_TRANSPORT;
  afterEach(() => {
    if (original === undefined) delete process.env.IBKR_FLEX_TRANSPORT;
    else process.env.IBKR_FLEX_TRANSPORT = original;
  });

  it('en producción sale por el relevo', async () => {
    delete process.env.IBKR_FLEX_TRANSPORT;
    const fetchOriginal = global.fetch;
    global.fetch = jest.fn(async () => json({ estado: 200, cuerpo: EXITO }));
    try {
      await transportePorDefecto()('SendRequest', { t: TOKEN, q: '1', v: '3' });
      const [url, opciones] = global.fetch.mock.calls[0];
      expect(url).toMatch(/\/v2\/ibkr\/flex$/);
      expect(opciones.method).toBe('POST');
    } finally {
      global.fetch = fetchOriginal;
    }
  });

  it('IBKR_FLEX_TRANSPORT=directo sale directo a IBKR', async () => {
    process.env.IBKR_FLEX_TRANSPORT = 'directo';
    const fetchOriginal = global.fetch;
    global.fetch = jest.fn(async () => ({ ok: true, status: 200, text: async () => EXITO }));
    try {
      const resultado = await transportePorDefecto()('SendRequest', { t: TOKEN, q: '1', v: '3' });
      expect(resultado).toEqual({ estado: 200, texto: EXITO });
      expect(global.fetch.mock.calls[0][0]).toMatch(/^https:\/\/ndcdyn\.interactivebrokers\.com\/.+\/SendRequest\?t=/);
    } finally {
      global.fetch = fetchOriginal;
    }
  });

  it('HU 8.2.3: transporteDirecto también envía el periodo fd/td a IBKR', async () => {
    const fetchImpl = jest.fn(async () => ({ ok: true, status: 200, text: async () => EXITO }));
    await transporteDirecto(fetchImpl)('SendRequest', { t: TOKEN, q: '1', v: '3', fd: '20220101', td: '20221231' });
    const parametros = new URL(fetchImpl.mock.calls[0][0]).searchParams;
    expect(parametros.get('fd')).toBe('20220101');
    expect(parametros.get('td')).toBe('20221231');
  });

  it('transporteDirecto conserva el detalle http de IBKR', async () => {
    const transporte = transporteDirecto(async () => ({ ok: false, status: 403, text: async () => '' }));
    expect(await transporte('SendRequest', { t: TOKEN, q: '1', v: '3' })).toEqual({ detalle: 'http:403' });
  });
});
