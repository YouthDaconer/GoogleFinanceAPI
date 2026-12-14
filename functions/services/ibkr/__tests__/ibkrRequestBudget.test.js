/**
 * HU 8.1 — Presupuesto de peticiones a IBKR por token (QA-10).
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/qa.md (QA-10)
 */

const documentos = new Map();
const firestoreFalso = {
  collection: () => ({
    doc: (id) => ({ id }),
  }),
  runTransaction: async (fn) => fn({
    get: async (ref) => ({ exists: documentos.has(ref.id), data: () => documentos.get(ref.id) }),
    set: (ref, datos) => { documentos.set(ref.id, datos); },
  }),
};
jest.mock('../../firebaseAdmin', () => ({ firestore: () => firestoreFalso }));

const {
  decidir, reservarPeticion, reservarConEspera, hashDeToken,
} = require('../ibkrRequestBudget');

const T0 = Date.parse('2026-11-27T15:00:00Z');

describe('decidir — 1 por segundo y 10 por minuto por token', () => {
  it('sin peticiones previas permite y guarda el sello', () => {
    expect(decidir([], T0)).toEqual({ permitido: true, sellos: [T0] });
  });

  it('niega una segunda petición en el mismo segundo', () => {
    expect(decidir([T0], T0 + 999).permitido).toBe(false);
    expect(decidir([T0], T0 + 1000).permitido).toBe(true);
  });

  it('niega la undécima petición del mismo minuto', () => {
    const diez = Array.from({ length: 10 }, (_, i) => T0 + i * 2000);
    expect(decidir(diez, T0 + 21000).permitido).toBe(false);
  });

  it('los sellos de hace más de un minuto no cuentan y se descartan', () => {
    const viejos = Array.from({ length: 10 }, (_, i) => T0 + i * 1000);
    const decision = decidir(viejos, T0 + 61000);
    expect(decision.permitido).toBe(true);
    expect(decision.sellos).toEqual([T0 + 2000, T0 + 3000, T0 + 4000, T0 + 5000, T0 + 6000, T0 + 7000, T0 + 8000, T0 + 9000, T0 + 61000]);
  });
});

describe('reservarPeticion — QA-10: 6 validaciones seguidas con el mismo token', () => {
  beforeEach(() => documentos.clear());

  it('nunca concede más de 10 peticiones por minuto ni 2 en el mismo segundo', async () => {
    const hash = hashDeToken('100000000000000000006666');
    const concedidas = [];
    // Cada validación pide SendRequest y GetStatement con 2 s de separación;
    // entre validaciones, 3 s.
    let reloj = T0;
    for (let validacion = 0; validacion < 6; validacion += 1) {
      for (const pausa of [0, 2000]) {
        reloj += pausa;
        if (await reservarPeticion(hash, reloj)) concedidas.push(reloj);
      }
      reloj += 3000;
    }

    expect(concedidas).toHaveLength(10);
    concedidas.forEach((sello, i) => {
      if (i > 0) expect(sello - concedidas[i - 1]).toBeGreaterThanOrEqual(1000);
    });
  });

  it('el documento se identifica por el hash del token, nunca por el token', async () => {
    const token = '100000000000000000006666';
    await reservarPeticion(hashDeToken(token), T0);

    const ids = [...documentos.keys()];
    expect(ids).toEqual([hashDeToken(token)]);
    expect(ids[0]).not.toContain(token);
    expect(ids[0]).toHaveLength(64);
  });
});

describe('decidir — cuánto falta para el cupo (HU 8.2.3, DT-4)', () => {
  it('a 400 ms de la última petición faltan 600 ms', () => {
    expect(decidir([T0], T0 + 400)).toEqual({ permitido: false, sellos: [T0], espera: 600 });
  });

  it('con el minuto lleno, falta lo que tarda en salir el sello más viejo', () => {
    const diez = Array.from({ length: 10 }, (_, i) => T0 + i * 2000);
    expect(decidir(diez, T0 + 21000).espera).toBe(39000);
  });
});

describe('reservarConEspera — una lectura de varios tramos (HU 8.2.3, QA-07)', () => {
  beforeEach(() => documentos.clear());

  function relojFalso() {
    let reloj = T0;
    return {
      ahora: () => reloj,
      esperar: jest.fn(async (ms) => { reloj += ms; }),
    };
  }

  it('25 peticiones seguidas: nunca 2 en un segundo ni 11 en un minuto', async () => {
    const hash = hashDeToken('100000000000000000006666');
    const { ahora, esperar } = relojFalso();
    const concedidas = [];

    for (let i = 0; i < 25; i += 1) {
      expect(await reservarConEspera(hash, { ahora, esperar })).toBe(true);
      concedidas.push(ahora());
    }

    concedidas.forEach((sello, i) => {
      if (i > 0) expect(sello - concedidas[i - 1]).toBeGreaterThanOrEqual(1000);
      const enElMinuto = concedidas.filter((otro) => otro <= sello && sello - otro < 60000);
      expect(enElMinuto.length).toBeLessThanOrEqual(10);
    });
    // La undécima espera a que salga la primera del minuto.
    expect(concedidas[10] - concedidas[0]).toBe(60000);
  });

  it('sin cupo dentro de la espera máxima devuelve false sin dormir de más', async () => {
    const hash = hashDeToken('100000000000000000006666');
    const { ahora, esperar } = relojFalso();
    for (let i = 0; i < 10; i += 1) await reservarConEspera(hash, { ahora, esperar });

    const antes = esperar.mock.calls.length;
    expect(await reservarConEspera(hash, { ahora, esperar, esperaMaxima: 30000 })).toBe(false);
    expect(esperar.mock.calls.length).toBe(antes);
  });
});
