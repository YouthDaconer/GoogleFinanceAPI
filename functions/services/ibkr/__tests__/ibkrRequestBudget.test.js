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

const { decidir, reservarPeticion, hashDeToken } = require('../ibkrRequestBudget');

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
