// Called by TestPaidUTXOStatusAuthFetch. BRC-103 signatures and BRC-105
// payment preparation use the paired SDK. The isolated wallet never broadcasts.
const assert = require('node:assert/strict')
const { AuthFetch, PrivateKey, ProtoWallet, Script, Transaction } = require(process.env.TERANODE_AUTHFETCH_SDK)

async function main() {
  const [free, paid, replica, reject, outpoint, payee, refusingPayee, expensive, cheaper, recovery] = process.argv.slice(2)
  const route = '/api/v1/utxos/status'
  const request = {
    method: 'POST',
    headers: { 'content-type': 'application/octet-stream' },
    body: Buffer.from(outpoint, 'hex'),
    paymentRetryAttempts: 1
  }
  let budget = 0
  let submitted = 0
  let walletDenials = 0
  let preparedOutput
  const recoveryHeaders = []
  let paymentHeader
  const payer = new ProtoWallet(PrivateKey.fromRandom())
  payer.abortAction = async () => ({ aborted: true })
  payer.createAction = async ({ outputs, options }) => {
    if (options.sendWith) {
      submitted++
      return { sendWithResults: options.sendWith.map(txid => ({ txid, status: 'unproven' })) }
    }
    assert.equal(options.noSend, true)
    assert.equal(outputs.length, 1)
    const { satoshis, lockingScript } = outputs[0]
    if (satoshis > budget) {
      walletDenials++
      throw new Error('Fixture wallet budget exceeded')
    }
    budget -= satoshis
    const source = new Transaction()
    source.addOutput({ satoshis: 1000, lockingScript: Script.fromASM('OP_TRUE') })
    const tx = new Transaction()
    tx.addInput({ sourceTransaction: source, sourceOutputIndex: 0, unlockingScript: Script.fromASM('OP_TRUE') })
    tx.addOutput(preparedOutput?.(satoshis, lockingScript) ?? { satoshis, lockingScript: Script.fromHex(lockingScript) })
    return { txid: tx.id('hex'), tx: tx.toAtomicBEEF() }
  }
  const fetchClient = (url, init) => {
    const header = new Headers(init?.headers).get('x-bsv-payment')
    if (header) paymentHeader = header
    if (header && String(url).startsWith(recovery + '/')) recoveryHeaders.push(header)
    return fetch(url, init)
  }
  const direct = await fetch(free + route, request)
  assert.equal(direct.status, 200)
  const expected = await direct.json()
  assert.equal(expected.results[0].status, 'unspent')
  assert.equal(expected.results[0].satoshis, 5_000_000_000)

  const authenticated = { ...request, expectedIdentityKey: payee }
  const options = { responseTimeoutMs: 5000 }
  const ordinary = new AuthFetch(payer, undefined, undefined, undefined, options, fetchClient)
  const quote = await ordinary.fetch(paid + route, { ...authenticated, allowPayments: false })
  assert.equal(quote.status, 402)
  assert.equal(quote.headers.get('x-bsv-payment-satoshis-required'), '7')
  const invalidQuery = await ordinary.fetch(paid + route + '?extra=1', { ...authenticated, allowPayments: false })
  assert.equal(invalidQuery.status, 400)
  const tooManyRecords = await ordinary.fetch(paid + route, {
    ...authenticated, allowPayments: false, body: Buffer.concat([request.body, request.body])
  })
  assert.equal(tooManyRecords.status, 413)
  await assert.rejects(ordinary.fetch(paid + route, authenticated), /Fixture wallet budget exceeded/)
  assert.equal(walletDenials, 1)
  assert.equal(submitted, 0)
  // The standard client validates the BRC-100 wallet's prepared output before submitting it.
  for (const wrongOutput of [
    (amount, script) => ({ satoshis: amount - 1, lockingScript: Script.fromHex(script) }),
    amount => ({ satoshis: amount, lockingScript: Script.fromASM('OP_TRUE') })
  ]) {
    budget = 7
    preparedOutput = wrongOutput
    await assert.rejects(ordinary.fetch(paid + route, authenticated), /Payment preparation could not produce a deliverable request/)
    assert.equal(submitted, 0)
  }
  preparedOutput = undefined
  let approvals = 0
  const auth = AuthFetch.withPaymentAuthorization(payer, quote => {
    assert.equal(quote.satoshis, 7)
    assert.equal(quote.serverIdentityKey, quote.url.startsWith(reject + '/') ? refusingPayee : payee)
    approvals++
    return quote.satoshis <= budget
  }, undefined, options, fetchClient)
  budget = 0
  await assert.rejects(auth.fetch(paid + route, authenticated), /payment was not authorized/)
  assert.equal(approvals, 1)
  assert.equal(submitted, 0)

  budget = 7
  const purchased = await auth.fetch(paid + route, authenticated)
  assert.equal(purchased.status, 200)
  assert.deepEqual(await purchased.json(), expected)
  const observedAt = purchased.headers.get('x-bsv-outpoint-observed-at')
  assert.match(observedAt, /^\d+$/)
  assert.ok(Math.abs(Date.now() - Number(observedAt)) < 10_000)
  assert.equal(budget, 0)
  assert.equal(submitted, 1)
  assert.ok(paymentHeader)
  const replay = await auth.fetch(replica + route, {
    ...authenticated,
    headers: { ...request.headers, 'x-bsv-payment': paymentHeader },
    allowPayments: false
  })
  assert.equal(replay.status, 200)
  assert.deepEqual(await replay.json(), expected)
  assert.equal(replay.headers.get('x-bsv-outpoint-observed-at'), observedAt)
  assert.equal(submitted, 1)
  const changed = Buffer.from(outpoint, 'hex')
  changed.writeUInt32LE(1, 32)
  const changedRequest = await auth.fetch(replica + route, {
    ...authenticated,
    headers: { ...request.headers, 'x-bsv-payment': paymentHeader },
    body: changed,
    allowPayments: false
  })
  assert.equal(changedRequest.status, 409)
  for (const [endpoint, status] of [[expensive, 400], [cheaper, 409]]) {
    const changedPrice = await auth.fetch(endpoint + route, {
      ...authenticated,
      headers: { ...request.headers, 'x-bsv-payment': paymentHeader },
      allowPayments: false
    })
    assert.equal(changedPrice.status, status)
  }
  assert.equal(submitted, 1)
  budget = 7
  assert.equal(approvals, 2)
  const denied = await auth.fetch(reject + route, { ...authenticated, expectedIdentityKey: refusingPayee })
  assert.equal(approvals, 3)
  assert.equal(denied.status, 400)
  assert.equal(submitted, 2)
  budget = 7
  const recovered = await auth.fetch(recovery + route, {
    ...authenticated, retryPaidServiceUnavailable: true, paymentRetryAttempts: 2
  })
  assert.equal(recovered.status, 200)
  assert.deepEqual(await recovered.json(), expected)
  assert.equal(recoveryHeaders.length, 2)
  assert.equal(recoveryHeaders[1], recoveryHeaders[0])
  assert.equal(submitted, 3)
  assert.equal(approvals, 4)
  console.log('AuthFetch verified the quote, refusal, replay, price change and signed 503 recovery with one submission')
}

main().catch(error => {
  console.error(error)
  process.exitCode = 1
})
