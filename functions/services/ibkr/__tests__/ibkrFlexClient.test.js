/**
 * HU 8.1 — Cliente del Flex Web Service (Escenarios 2 y 4, RN-8.1-D, RN-8.1-F).
 *
 * IBKR se simula: `fetchImpl` responde según una secuencia y `esperar` avanza
 * un reloj falso, así que los 60 s de espera corren en milisegundos.
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/qa.md (QA-06, QA-09, QA-10, QA-12)
 */

const { obtenerInforme, IbkrFlexError, leerRespuestaDeEstado } = require('../ibkrFlexClient');

const TOKEN = '100000000000000000006666';
const CONSULTA = '900001';

const exito = (referencia = '5551234') =>
  `<FlexStatementResponse timestamp="27 November, 2026 10:00 AM EST"><Status>Success</Status><ReferenceCode>${referencia}</ReferenceCode><Url>https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService/GetStatement</Url></FlexStatementResponse>`;
const fallo = (codigo, estado = 'Fail') =>
  `<FlexStatementResponse timestamp="x"><Status>${estado}</Status><ErrorCode>${codigo}</ErrorCode><ErrorMessage>mensaje de IBKR</ErrorMessage></FlexStatementResponse>`;
const INFORME = '<FlexQueryResponse queryName="q" type="AF"><FlexStatements count="1"><FlexStatement accountId="U1234567"><Trades /></FlexStatement></FlexStatements></FlexQueryResponse>';

const respuesta = (cuerpo, ok = true) => ({ ok, status: ok ? 200 : 503, text: async () => cuerpo });

/**
 * Un IBKR simulado: `SendRequest` responde `envio`, y cada `GetStatement`
 * consume la siguiente respuesta de `informes` (la última se repite).
 */
function montarIbkr({ envio = respuesta(exito()), informes = [respuesta(INFORME)], reservar = async () => true } = {}) {
  let reloj = 0;
  const peticiones = [];
  let indice = 0;
  const fetchImpl = jest.fn(async (url, opciones) => {
    peticiones.push({ url, opciones, en: reloj });
    if (url.includes('/SendRequest?')) {
      if (envio instanceof Error) throw envio;
      return envio;
    }
    const siguiente = informes[Math.min(indice, informes.length - 1)];
    indice += 1;
    if (siguiente instanceof Error) throw siguiente;
    return siguiente;
  });
  const esperar = jest.fn(async (ms) => { reloj += ms; });
  const ahora = () => reloj;
  const ejecutar = (periodo) => obtenerInforme({ token: TOKEN, queryId: CONSULTA, reservar, periodo, fetchImpl, esperar, ahora });
  return { ejecutar, peticiones, fetchImpl };
}

async function causaDe(promesa) {
  try {
    await promesa;
  } catch (error) {
    return error;
  }
  throw new Error('se esperaba un rechazo');
}

describe('obtenerInforme — flujo correcto (Escenario 1)', () => {
  it('pide SendRequest y luego GetStatement con la referencia, v=3 y User-Agent', async () => {
    const { ejecutar, peticiones } = montarIbkr();

    const resultado = await ejecutar();

    expect(resultado).toEqual({ formato: 'xml', contenido: INFORME });
    expect(peticiones).toHaveLength(2);
    expect(peticiones[0].url).toBe(`https://ndcdyn.interactivebrokers.com/AccountManagement/FlexWebService/SendRequest?t=${TOKEN}&q=${CONSULTA}&v=3`);
    expect(peticiones[1].url).toContain('/GetStatement?');
    expect(peticiones[1].url).toContain('q=5551234');
    expect(peticiones[0].opciones.headers['User-Agent']).toBe('Portastock/1.0');
  });

  it('un informe en CSV vuelve como formato no XML (DT-2), no como error', async () => {
    const { ejecutar } = montarIbkr({ informes: [respuesta('"ClientAccountID","Symbol","TradeID"\n"U1","VOO","1"')] });

    await expect(ejecutar()).resolves.toEqual({ formato: 'noXml' });
  });
});

describe('obtenerInforme — IBKR rechaza el acceso (Escenario 2, QA-06)', () => {
  it.each([
    [1012, 'tokenVencido'],
    [1015, 'tokenInvalido'],
    [1014, 'consultaInvalida'],
    [1013, 'restriccionIp'],
    [1011, 'cuentaInactiva'],
  ])('el código %i en SendRequest es la causa %s, sin pedir el informe', async (codigo, causa) => {
    const { ejecutar, peticiones } = montarIbkr({ envio: respuesta(fallo(codigo)) });

    const error = await causaDe(ejecutar());

    expect(error).toBeInstanceOf(IbkrFlexError);
    expect(error.causa).toBe(causa);
    expect(error.codigoIbkr).toBe(codigo);
    expect(peticiones).toHaveLength(1);
  });
});

describe('obtenerInforme — IBKR ocupado, lento o irreconocible (Escenario 4, QA-09)', () => {
  it.each([1001, 1003, 1004, 1009, 1021])('el código %i es «IBKR no disponible»', async (codigo) => {
    const { ejecutar } = montarIbkr({ envio: respuesta(fallo(codigo)) });

    const error = await causaDe(ejecutar());

    expect(error.causa).toBe('ibkrNoDisponible');
    expect(error.codigoIbkr).toBe(codigo);
  });

  it('una página HTML en lugar del informe es «IBKR no disponible»', async () => {
    const { ejecutar } = montarIbkr({ informes: [respuesta('<html><body>Error 503</body></html>')] });

    expect((await causaDe(ejecutar())).causa).toBe('ibkrNoDisponible');
  });

  it('un HTTP 503 es «IBKR no disponible»', async () => {
    const { ejecutar } = montarIbkr({ envio: respuesta('', false) });

    expect((await causaDe(ejecutar())).causa).toBe('ibkrNoDisponible');
  });

  it('sin respuesta (la conexión no contesta) es «IBKR no disponible»', async () => {
    const { ejecutar } = montarIbkr({ envio: new Error('The operation was aborted due to timeout') });

    expect((await causaDe(ejecutar())).causa).toBe('ibkrNoDisponible');
  });

  it('el detalle para los registros dice el código HTTP, sin URL', async () => {
    const { ejecutar } = montarIbkr({ envio: Object.assign(respuesta('', false), { status: 403 }) });

    expect((await causaDe(ejecutar())).detalle).toBe('http:403');
  });

  it('el detalle de un error de red es solo su código, nunca el mensaje (puede traer el token)', async () => {
    const error = new TypeError('fetch failed https://x/SendRequest?t=TOKENSECRETO123&q=1');
    error.cause = { code: 'ECONNRESET', message: 'socket hang up ?t=TOKENSECRETO123' };
    const { ejecutar } = montarIbkr({ envio: error });

    const fallo = await causaDe(ejecutar());

    expect(fallo.detalle).toBe('red:ECONNRESET');
    expect(JSON.stringify({ ...fallo, message: fallo.message })).not.toContain('TOKENSECRETO123');
  });

  it('una respuesta irreconocible al enviar la consulta queda marcada como tal', async () => {
    const { ejecutar } = montarIbkr({ envio: respuesta('<html>Access Denied</html>') });

    expect((await causaDe(ejecutar())).detalle).toBe('envioIrreconocible');
  });

  it.each([
    [1018, 'demasiadasPeticiones'],
    [1025, 'demasiadosIntentos'],
  ])('con %i no se vuelve a consultar a IBKR', async (codigo, causa) => {
    const { ejecutar, peticiones } = montarIbkr({ informes: [respuesta(fallo(codigo))] });

    const error = await causaDe(ejecutar());

    expect(error.causa).toBe(causa);
    expect(peticiones).toHaveLength(2);
  });

  it('1019 durante 50 s y luego el informe: la validación sale bien', async () => {
    // GetStatement a los 2, 9, 16, 23, 30, 37, 44 s responde 1019; a los 51 s, el informe.
    const informes = [...Array(7).fill(respuesta(fallo(1019, 'Warn'))), respuesta(INFORME)];
    const { ejecutar, peticiones } = montarIbkr({ informes });

    await expect(ejecutar()).resolves.toEqual({ formato: 'xml', contenido: INFORME });
    expect(peticiones[peticiones.length - 1].en).toBe(51000);
  });

  it('1019 durante 61 s: «informe en generación», sin pasar de 60 s ni de 10 peticiones', async () => {
    const { ejecutar, peticiones } = montarIbkr({ informes: [respuesta(fallo(1019, 'Warn'))] });

    const error = await causaDe(ejecutar());

    expect(error.causa).toBe('informeEnGeneracion');
    expect(error.codigoIbkr).toBe(1019);
    expect(peticiones.length).toBeLessThanOrEqual(10);
    expect(Math.max(...peticiones.map((p) => p.en))).toBeLessThanOrEqual(60000);
  });
});

describe('obtenerInforme — presupuesto por token (QA-10)', () => {
  it('sin cupo no se llama a IBKR y la causa es «demasiadas peticiones»', async () => {
    const { ejecutar, fetchImpl } = montarIbkr({ reservar: async () => false });

    const error = await causaDe(ejecutar());

    expect(error.causa).toBe('demasiadasPeticiones');
    expect(fetchImpl).not.toHaveBeenCalled();
  });

  it('se reserva cupo antes de cada petición', async () => {
    const reservar = jest.fn(async () => true);
    const { ejecutar } = montarIbkr({ reservar });

    await ejecutar();

    expect(reservar).toHaveBeenCalledTimes(2);
  });
});

describe('el token nunca sale en un error (RN-8.1-F, QA-12)', () => {
  it('un error de red que trae la URL no la propaga', async () => {
    const { ejecutar } = montarIbkr({
      envio: new Error(`fetch failed: https://ndcdyn.interactivebrokers.com/…/SendRequest?t=${TOKEN}&q=900001&v=3`),
    });

    const error = await causaDe(ejecutar());

    expect(error.message).not.toContain(TOKEN);
    expect(JSON.stringify(error)).not.toContain(TOKEN);
  });

  it('ningún rechazo de IBKR lleva el token en el mensaje', async () => {
    for (const codigo of [1012, 1015, 1018, 1025, 1001]) {
      const { ejecutar } = montarIbkr({ envio: respuesta(fallo(codigo)) });
      const error = await causaDe(ejecutar());
      expect(error.message).not.toContain(TOKEN);
    }
  });
});

describe('leerRespuestaDeEstado', () => {
  it('lee el estado, la referencia y el código', () => {
    expect(leerRespuestaDeEstado(exito('42'))).toEqual({ estado: 'Success', referencia: '42', codigo: null });
    expect(leerRespuestaDeEstado(fallo(1019, 'Warn'))).toEqual({ estado: 'Warn', referencia: null, codigo: 1019 });
  });

  it('un texto que no es una respuesta de estado devuelve null', () => {
    expect(leerRespuestaDeEstado('<html></html>')).toBeNull();
  });
});

describe('obtenerInforme — periodo por petición (HU 8.2.3, DT-1)', () => {
  it('con periodo, SendRequest lleva fd y td en yyyymmdd; GetStatement no', async () => {
    const { ejecutar, peticiones } = montarIbkr();

    await ejecutar({ desde: '2022-01-01', hasta: '2022-12-31' });

    const [envio, informe] = peticiones.map((p) => new URL(p.url).searchParams);
    expect(envio.get('fd')).toBe('20220101');
    expect(envio.get('td')).toBe('20221231');
    expect(envio.get('q')).toBe(CONSULTA);
    expect(informe.has('fd')).toBe(false);
    expect(informe.has('td')).toBe(false);
  });

  it('sin periodo, SendRequest es la de la HU 8.1 (el periodo de la consulta)', async () => {
    const { ejecutar, peticiones } = montarIbkr();

    await ejecutar();

    const envio = new URL(peticiones[0].url).searchParams;
    expect(envio.has('fd')).toBe(false);
    expect(envio.has('td')).toBe(false);
  });
});
