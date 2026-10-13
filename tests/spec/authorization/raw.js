// The official driver replaces lsid. Raw SCRAM is needed to exercise owners
// across sockets and to send explicit uid/session keys without driver rewriting.
const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const { Raw } = require('../retryable/raw');
const { Binary } = require('../../e2e/node_modules/mongodb');
const bytes = (value) => Buffer.from(value.buffer);
const hmac = (key, value) => crypto.createHmac('sha256', key).update(value).digest();

class AuthRaw extends Raw {
    async connect() {
        await super.connect();
        // Raw.connect removes its listeners after the hello. Restore bounded
        // failure handling for this longer-lived security harness.
        const fail = (error) => {
            this.failed = error;
            for (const pending of this.pending.splice(0)) pending.reject(error);
        };
        this.sock.on('error', fail);
        this.sock.on('close', () => fail(new Error('raw socket closed')));
        this.sock.setTimeout(10000, () => this.sock.destroy(new Error('raw command timed out')));
        return this;
    }

    async authenticate(user, password, database = 'admin') {
        const nonce = crypto.randomBytes(18).toString('base64');
        const escaped = user.replaceAll('=', '=3D').replaceAll(',', '=2C');
        const bare = `n=${escaped},r=${nonce}`;
        const first = await this.cmd({
            saslStart: 1, mechanism: 'SCRAM-SHA-256',
            payload: new Binary(Buffer.from(`n,,${bare}`)), $db: database,
        });
        if (first.ok !== 1) throw Object.assign(new Error(first.errmsg), { code: first.code });
        const serverFirst = bytes(first.payload).toString();
        const fields = Object.fromEntries(serverFirst.split(',').map((field) =>
            [field.slice(0, 1), field.slice(2)]));
        assert.ok(fields.r.startsWith(nonce));
        const final = `c=biws,r=${fields.r}`;
        const salted = crypto.pbkdf2Sync(password, Buffer.from(fields.s, 'base64'), Number(fields.i), 32, 'sha256');
        const clientKey = hmac(salted, 'Client Key');
        const storedKey = crypto.createHash('sha256').update(clientKey).digest();
        const message = `${bare},${serverFirst},${final}`;
        const signature = hmac(storedKey, message);
        const proof = Buffer.from(clientKey.map((byte, i) => byte ^ signature[i]));
        const reply = await this.cmd({
            saslContinue: 1, conversationId: first.conversationId,
            payload: new Binary(Buffer.from(`${final},p=${proof.toString('base64')}`)), $db: database,
        });
        if (reply.ok !== 1) throw Object.assign(new Error(reply.errmsg), { code: reply.code });
        const expected = hmac(hmac(salted, 'Server Key'), message).toString('base64');
        assert.equal(bytes(reply.payload).toString(), `v=${expected}`);
        if (!reply.done) {
            const done = await this.cmd({
                saslContinue: 1, conversationId: first.conversationId,
                payload: new Binary(Buffer.alloc(0)), $db: database,
            });
            assert.equal(done.ok, 1, JSON.stringify(done));
            assert.equal(done.done, true);
        }
        return this;
    }
}

module.exports = { AuthRaw, bytes };
