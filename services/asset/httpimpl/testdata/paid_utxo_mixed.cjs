// TestPaidUTXOStatusAuthFetch supplies the SQLite chain headers independently of
// the Asset HTTP server. All status, transaction and BUMP reads cross loopback.
const assert = require('node:assert/strict')
const { createHash } = require('node:crypto')
const [local, identityKey, funding, spender, bodyless, limited, encoded] = process.argv.slice(2)
assert.match(local, /^http:\/\/127\.0\.0\.1:\d+$/)
const origin = 'https://paid-status.example'
const wire = globalThis.fetch.bind(globalThis)
const evidence = []
let batch

// AuthFetch captures its transport at module initialization. Redirect only
// this fixture's host, preserving signed headers, payload and response.
globalThis.fetch = async (input, init) => {
  const url = new URL(input instanceof Request ? input.url : input)
  assert.equal(url.origin, origin)
  assert.equal(url.search, '')
  assert.equal(init.redirect, 'error')
  if (init.method === 'GET') {
    assert.equal(init.credentials, 'omit')
    assert.match(url.pathname, /^\/api\/v1\/(tx|merkle_proof)\/[0-9a-f]{64}$/)
    evidence.push(url.pathname)
  } else {
    assert.equal(init.method, 'POST')
    assert.ok(['/.well-known/auth', '/api/v1/utxos/status'].includes(url.pathname))
  }
  const response = await wire(new URL(url.pathname, local), init)
  if (response.ok && url.pathname === '/api/v1/utxos/status') {
    assert.equal(batch, undefined)
    batch = await response.clone().json()
  }
  return response
}

const { PrivateKey, ProtoWallet, Script, Transaction } = require(process.env.TERANODE_AUTHFETCH_SDK)
const { Services } = require(process.env.TERANODE_AUTHFETCH_SERVICES)
const headers = new Map(Object.entries(JSON.parse(encoded)).map(([h, hex]) => [Number(h), Buffer.from(hex, 'hex')]))
const height = Math.max(...headers.keys())
const sha = data => createHash('sha256').update(data).digest()
const tip = { height, hash: sha(sha(headers.get(height))).reverse().toString('hex') }
const root = h => Buffer.from(headers.get(h).subarray(36, 68)).reverse().toString('hex')

async function main() {
  const payer = new ProtoWallet(PrivateKey.fromRandom())
  payer.getNetwork = async () => ({ network: 'mainnet' })
  payer.abortAction = async () => ({ aborted: true })
  let prepared
  let submitted = 0
  payer.createAction = async ({ outputs, options }, originator) => {
    assert.equal(originator, new URL(origin).hostname)
    if (options.sendWith) {
      assert.deepEqual(options.sendWith, [prepared])
      submitted++
      return { sendWithResults: [{ txid: prepared, status: 'unproven' }] }
    }
    assert.equal(prepared, undefined)
    assert.equal(options.noSend, true)
    assert.equal(outputs.length, 1)
    assert.equal(outputs[0].satoshis, 7)
    const source = new Transaction()
    source.addOutput({ satoshis: 1000, lockingScript: Script.fromASM('OP_TRUE') })
    const tx = new Transaction()
    tx.addInput({ sourceTransaction: source, sourceOutputIndex: 0, unlockingScript: Script.fromASM('OP_TRUE') })
    tx.addOutput({ satoshis: 7, lockingScript: Script.fromHex(outputs[0].lockingScript) })
    prepared = tx.id('hex')
    return { txid: prepared, tx: tx.toAtomicBEEF() }
  }

  const services = new Services({
    ...Services.createDefaultOptions('main'),
    paidOutpointSources: [{ name: 'mixed', chain: 'main', url: origin + '/api/v1', identityKey }]
  })
  services.getHeight = async () => height
  services.getHeaderForHeight = async h => Array.from(headers.get(h) ?? [])
  services.getChainTracker = async () => ({
    currentHeight: async () => height,
    isValidRootForHeight: async (hash, h) => headers.has(h) && root(h) === hash
  })
  const points = [
    { txid: funding, vout: 0 },
    { txid: funding, vout: 1 },
    { txid: funding, vout: 2 },
    { txid: bodyless, vout: 0 },
    { txid: limited, vout: 0 }
  ]
  const rows = await services.withOutpointPayments(payer).getOutpointStatuses(points)
  assert.equal(submitted, 1)
  assert.deepEqual(rows.map(({ txid, vout }) => ({ txid, vout })), points)
  assert.deepEqual(rows.map(row => row.status), ['unspent', 'spent', 'unknown', 'unknown', 'unknown'])
  for (const row of rows) {
    assert.deepEqual(row.tip, tip)
    assert.equal(row.source, 'mixed')
  }
  assert.equal(rows[0].blockHeight, height - 1)
  assert.equal(rows[1].spender, spender)
  assert.equal(rows[1].vin, 1)
  assert.equal(rows[1].blockHeight, height)
  assert.equal(batch.results[2].reason, 'reassigned')
  assert.equal(batch.results[3].status, 'unspent')
  assert.equal(batch.results[4].reason, 'funding_body_unavailable')
  for (const row of batch.results.slice(2)) {
    assert.equal(row.satoshis, undefined)
    assert.equal(row.lockingScriptSha256, undefined)
  }
  assert.deepEqual(evidence.sort(), [funding, spender].flatMap(id => [
    '/api/v1/tx/' + id, '/api/v1/merkle_proof/' + id
  ]).sort())
  console.log('Wallet Toolbox verified one 7-satoshi batch, spender input 1, both Go BUMPs and three unknown outputs.')
}

main().catch(error => {
  console.error(error)
  process.exitCode = 1
})
