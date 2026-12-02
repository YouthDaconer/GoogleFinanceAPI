/**
 * HU 6.17 — Una sesión corta de la bolsa es un día hábil.
 *
 * La sincronización de festivos guarda en `marketHolidays/US.holidays` solo los cierres completos
 * (RN-6.17-A/B/C), reemplaza el calendario anterior (RN-6.17-D) y no escribe si Finnhub falla (RN-6.17-E).
 *
 * @see platform-docs/stories/6.17-sesion-corta-dia-habil/qa.md
 */

// Documento simulado de Firestore: con `{ merge: true }` fusiona los mapas anidados como Firestore;
// sin opciones reemplaza el documento completo.
let mockDocumento = null;
const mockSet = jest.fn(async (datos, opciones) => {
  if (opciones && opciones.merge && mockDocumento) {
    const fusion = { ...mockDocumento };
    for (const [campo, valor] of Object.entries(datos)) {
      const esMapa = valor && typeof valor === 'object' && !Array.isArray(valor);
      fusion[campo] = esMapa ? { ...(mockDocumento[campo] || {}), ...valor } : valor;
    }
    mockDocumento = fusion;
  } else {
    mockDocumento = { ...datos };
  }
});

jest.mock('firebase-admin', () => {
  const firestore = () => ({ collection: () => ({ doc: () => ({ set: mockSet }) }) });
  firestore.FieldValue = { serverTimestamp: () => 'SERVER_TIMESTAMP' };
  return { app: jest.fn(), initializeApp: jest.fn(), firestore };
});
jest.mock('axios', () => ({ get: jest.fn() }));
jest.mock('firebase-functions/v2/scheduler', () => ({ onSchedule: jest.fn(() => ({})) }));
jest.mock('firebase-functions/v2/https', () => ({ onRequest: jest.fn(() => ({})) }));
jest.mock('../cacheService', () => ({ getCachedMarketStatus: jest.fn(), cacheMarketStatus: jest.fn() }));

const axios = require('axios');
const { syncMarketHolidays } = require('../marketStatusService');

// Respuesta R1 del proveedor (qa.md)
const respuestaR1 = () => ({
  data: {
    data: [
      { atDate: '2026-11-26', eventName: 'Thanksgiving Day', tradingHour: '' },
      { atDate: '2026-11-27', eventName: 'Thanksgiving Day', tradingHour: '09:30-13:00' },
      { atDate: '2026-12-24', eventName: 'Christmas', tradingHour: '09:30-13:00' },
      { atDate: '2026-12-25', eventName: 'Christmas', tradingHour: '' },
      { atDate: '2027-01-01', eventName: "New Year's Day", tradingHour: '' }
    ]
  }
});

describe('HU 6.17 — syncMarketHolidays', () => {
  beforeEach(() => {
    mockDocumento = null;
    mockSet.mockClear();
    axios.get.mockReset();
    jest.spyOn(console, 'log').mockImplementation(() => {});
    jest.spyOn(console, 'error').mockImplementation(() => {});
  });

  afterEach(() => jest.restoreAllMocks());

  it('QA-01: solo los días sin horario quedan como festivo y la lista completa conserva el horario (RN-6.17-A/B/C)', async () => {
    axios.get.mockResolvedValue(respuestaR1());

    const resultado = await syncMarketHolidays();

    expect(resultado.success).toBe(true);
    expect(Object.keys(mockDocumento.holidays).sort()).toEqual(['2026-11-26', '2026-12-25', '2027-01-01']);
    expect(mockDocumento.holidayList).toHaveLength(5);
    expect(mockDocumento.holidayList.find(d => d.date === '2026-11-27').tradingHour).toBe('09:30-13:00');
    expect(mockDocumento.holidayList.find(d => d.date === '2026-12-24').tradingHour).toBe('09:30-13:00');
    expect(mockDocumento.holidayList.find(d => d.date === '2026-11-26').tradingHour).toBeNull();
  });

  it('QA-02: una sesión corta guardada antes se retira al sincronizar (RN-6.17-D)', async () => {
    mockDocumento = {
      exchange: 'US',
      holidays: {
        '2025-11-28': 'Thanksgiving Day',
        '2026-11-26': 'Thanksgiving Day',
        '2026-11-27': 'Thanksgiving Day',
        '2026-12-24': 'Christmas',
        '2026-12-25': 'Christmas'
      }
    };
    axios.get.mockResolvedValue(respuestaR1());

    await syncMarketHolidays();

    expect(Object.keys(mockDocumento.holidays).sort()).toEqual(['2026-11-26', '2026-12-25', '2027-01-01']);
  });

  it.each([
    ['error de red', () => axios.get.mockRejectedValue(new Error('ECONNRESET'))],
    ['respuesta sin lista de días', () => axios.get.mockResolvedValue({ data: {} })]
  ])('QA-04: con %s el calendario guardado no cambia y se informa el fallo (RN-6.17-E)', async (_caso, prepararProveedor) => {
    const calendarioPrevio = { exchange: 'US', holidays: { '2026-11-26': 'Thanksgiving Day' } };
    mockDocumento = calendarioPrevio;
    prepararProveedor();

    const resultado = await syncMarketHolidays();

    expect(resultado.success).toBe(false);
    expect(mockSet).not.toHaveBeenCalled();
    expect(mockDocumento).toBe(calendarioPrevio);
  });
});
