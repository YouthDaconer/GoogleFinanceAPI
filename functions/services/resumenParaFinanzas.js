/**
 * Para copiar en las funciones de Portastock (CommonJS, Node 22). Entrega el resumen de las cuentas de UN usuario a
 * quien tenga la clave. Solo consulta: aquí no hay ninguna operación que escriba.
 *
 * Los pasos para publicarla están en platform-docs/stories/7.1-valor-de-mis-inversiones/pasos-portastock.md.
 */
const { createHash, timingSafeEqual } = require('node:crypto')

const LARGO_MINIMO = 20
const huella = (x) => createHash('sha256').update(x).digest()

/** Compara sin revelar cuánto se acertó. */
function autorizado(cabecera, clave) {
  if (typeof clave !== 'string' || clave.length < LARGO_MINIMO) return false
  return timingSafeEqual(huella(String(cabecera ?? '')), huella(`Bearer ${clave}`))
}

const docs = async (consulta) => (await consulta.get()).docs.map((d) => ({ ...d.data(), id: d.id }))
const numero = (x) => (typeof x === 'number' && Number.isFinite(x) ? x : null)
/** Las unidades a veces llegan como texto. */
const unidades = (x) => (typeof x === 'string' ? Number.parseFloat(x) || 0 : (numero(x) ?? 0))
function dia(x) {
  if (typeof x === 'string') return x.slice(0, 10)
  return x && typeof x.toDate === 'function' ? x.toDate().toISOString().slice(0, 10) : null
}

/** Lo mismo que `portastock/leer_portafolio.py`: cierre, valor y efectivo de cada cuenta, y qué falta por contar. */
async function resumenDe(db, uid) {
  if (typeof uid !== 'string' || !uid) throw new Error('Falta el usuario.')
  const leido = new Date().toISOString()
  const suyas = await docs(db.collection('portfolioAccounts').where('userId', '==', uid))
  const cuentas = await Promise.all(
    suyas.map(async (c) => {
      const cierres = db.collection(`portfolioPerformance/${uid}/accounts/${c.id}/dates`)
      const [activos, [cierre]] = await Promise.all([
        docs(db.collection('assets').where('portfolioAccount', '==', c.id)),
        docs(cierres.orderBy('date', 'desc').limit(1)),
      ])
      const hoy = {}
      for (const a of activos) {
        if (a.isActive !== true) continue
        const clave = `${a.name}_${a.assetType}`
        hoy[clave] = (hoy[clave] ?? 0) + unidades(a.units)
      }
      const alCierre = cierre?.USD?.assetPerformance ?? {}
      const todos = [...new Set([...Object.keys(hoy), ...Object.keys(alCierre)])]
      const saldos = Object.entries(c.balances ?? {})
      return {
        cuenta: String(c.name ?? 'Sin nombre'),
        activa: c.isActive !== false,
        fechaCierre: dia(cierre?.date),
        valorUSD: numero(cierre?.USD?.totalValue),
        valorCOP: numero(cierre?.COP?.totalValue),
        efectivo: Object.fromEntries(saldos.filter(([, x]) => numero(x) !== null)),
        efectivoSinLeer: saldos.filter(([, x]) => numero(x) === null).map(([divisa]) => divisa),
        activosAbiertos: Object.values(hoy).filter((x) => x !== 0).length,
        // Lo comprado o vendido que el cierre no tiene, y lo que valoró en cero porque no había precio.
        unidadesDistintas: todos.filter((k) => Math.abs((hoy[k] ?? 0) - unidades(alCierre[k]?.units)) > 1e-6),
        sinPrecio: Object.keys(alCierre).filter(
          (k) => unidades(alCierre[k]?.units) !== 0 && !(numero(alCierre[k]?.totalValue) > 0),
        ),
      }
    }),
  )
  return { leido, cuentas }
}

/** Lo que atiende la función. `acceso` es el secreto: {"uid":"…","clave":"…"}. */
async function atender(pedido, respuesta, { db, acceso, avisar }) {
  respuesta.set('Cache-Control', 'no-store')
  let uid, clave
  try {
    ;({ uid, clave } = JSON.parse(acceso))
  } catch {
    avisar('El secreto FINANZAS_ACCESO no tiene la forma esperada.')
    return respuesta.status(500).json({ error: 'configuracion' })
  }
  if (!autorizado(pedido.get('Authorization'), clave)) return respuesta.status(401).json({ error: 'clave' })
  if (pedido.method !== 'GET') return respuesta.status(405).json({ error: 'metodo' })
  try {
    return respuesta.status(200).json(await resumenDe(db, uid))
  } catch (error) {
    // Ni cifras ni identificadores en el registro.
    avisar(`No se pudo leer el resumen: ${error.code ?? error.name}`)
    return respuesta.status(500).json({ error: 'lectura' })
  }
}

module.exports = { atender, autorizado, resumenDe }
