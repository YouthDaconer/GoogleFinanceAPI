/**
 * HU 8.1 — El token se guarda cifrado con Cloud KMS, y nunca en claro (RN-8.1-F).
 *
 * @see platform-docs/stories/8.1-conectar-cuenta-ibkr/qa.md (QA-12)
 */

const mockEncrypt = jest.fn();
const mockDecrypt = jest.fn();
jest.mock('@google-cloud/kms', () => ({
  KeyManagementServiceClient: jest.fn(() => ({
    encrypt: (...args) => mockEncrypt(...args),
    decrypt: (...args) => mockDecrypt(...args),
  })),
}));

const { cifrarToken, descifrarToken } = require('../ibkrTokenVault');
const { ultimos4, ocultarToken } = require('../ibkrRedaction');

const TOKEN = '100000000000000000006666';
const LLAVE = 'projects/portafolio-inversiones/locations/us-central1/keyRings/portastock/cryptoKeys/ibkr-token';

describe('cifrarToken — HU 8.1 RN-8.1-F', () => {
  beforeEach(() => {
    mockEncrypt.mockResolvedValue([{
      ciphertext: Buffer.from('cifrado-opaco'),
      name: `${LLAVE}/cryptoKeyVersions/1`,
    }]);
  });

  it('cifra con la llave ibkr-token del proyecto', async () => {
    await cifrarToken(TOKEN);

    expect(mockEncrypt).toHaveBeenCalledWith({ name: LLAVE, plaintext: Buffer.from(TOKEN, 'utf8') });
  });

  it('devuelve el cifrado en base64 y la versión de la llave, nunca el token', async () => {
    const resultado = await cifrarToken(TOKEN);

    expect(resultado).toEqual({
      tokenCiphertext: Buffer.from('cifrado-opaco').toString('base64'),
      kmsKey: `${LLAVE}/cryptoKeyVersions/1`,
    });
    expect(JSON.stringify(resultado)).not.toContain(TOKEN);
  });
});

describe('redacción del token — HU 8.1 RN-8.1-F (QA-12)', () => {
  it('ultimos4 deja solo los 4 últimos caracteres (6666)', () => {
    expect(ultimos4(TOKEN)).toBe('6666');
  });

  it('ocultarToken quita el token literal y el parámetro t= de una URL', () => {
    const texto = `fallo en https://x/SendRequest?t=${TOKEN}&q=900001&v=3 con ${TOKEN}`;

    const oculto = ocultarToken(texto, TOKEN);

    expect(oculto).not.toContain(TOKEN);
    expect(oculto).toContain('?t=••••&q=900001');
    expect(oculto).toContain('••••6666');
  });

  it('sin token conocido igual oculta el parámetro t=', () => {
    expect(ocultarToken('GetStatement?t=200000000000000000007777&q=1')).toBe('GetStatement?t=••••&q=1');
  });
});

describe('descifrarToken — HU 8.2.1 (T3)', () => {
  it('descifra con la llave ibkr-token el cifrado en base64 que guardó cifrarToken', async () => {
    mockDecrypt.mockResolvedValue([{ plaintext: Buffer.from(TOKEN, 'utf8') }]);
    const cifrado = Buffer.from('cifrado-opaco').toString('base64');

    const token = await descifrarToken(cifrado);

    expect(token).toBe(TOKEN);
    expect(mockDecrypt).toHaveBeenCalledWith({ name: LLAVE, ciphertext: Buffer.from('cifrado-opaco') });
  });
});
