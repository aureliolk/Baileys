import { jest } from '@jest/globals'
import P from 'pino'
import { proto } from '../../../WAProto/index.js'
import { AbstractSocketClient } from '../../Socket/Client/types'
import type { AuthenticationCreds, SignalDataTypeMap, SignalKeyStore, WAMessage } from '../../Types'
import type { BinaryNode } from '../../WABinary'

/** In-memory socket client: never connects, records every frame the socket sends */
class FakeSocketClient extends AbstractSocketClient {
	sent: Uint8Array[] = []
	get isOpen() {
		return true
	}
	get isClosed() {
		return false
	}
	get isClosing() {
		return false
	}
	get isConnecting() {
		return false
	}
	connect() {}
	close() {}
	send(data: Uint8Array | string, cb?: (err?: Error) => void) {
		this.sent.push(typeof data === 'string' ? Buffer.from(data) : Uint8Array.from(data))
		cb?.()
		return true
	}
}

jest.unstable_mockModule('../../Socket/Client/index', () => ({
	AbstractSocketClient,
	WebSocketClient: FakeSocketClient
}))

const { DEFAULT_CONNECTION_CONFIG } = await import('../../Defaults')
const { default: makeWASocket } = await import('../../Socket')
const { addTransactionCapability, initAuthCreds } = await import('../../Utils/auth-utils')
const { Curve, generateSignalPubKey } = await import('../../Utils/crypto')
const { encodeWAMessage } = await import('../../Utils/generics')
const { decodeBinaryNode } = await import('../../WABinary')

const ME_PN = '5511999999999:4@s.whatsapp.net'
const ME_LID = '123456789012345:4@lid'
const BOT = '1807055946647699@bot'
const BUSINESS_PN = '5511888888888@s.whatsapp.net'
const BUSINESS_LID = '222222222222222@lid'
const GROUP = '120363000000000000@g.us'

const logger = P({ level: 'silent' })

const memoryKeys = (): SignalKeyStore => {
	const data = new Map<string, unknown>()
	return {
		get: async <T extends keyof SignalDataTypeMap>(type: T, ids: string[]) =>
			Object.fromEntries(ids.filter(id => data.has(`${type}:${id}`)).map(id => [id, data.get(`${type}:${id}`)])) as {
				[id: string]: SignalDataTypeMap[T]
			},
		set: async changes => {
			for (const [type, entries] of Object.entries(changes)) {
				for (const [id, value] of Object.entries(entries as Record<string, unknown>)) {
					data.set(`${type}:${id}`, value)
				}
			}
		}
	}
}

const decodeSentFrame = async (frame: Uint8Array): Promise<BinaryNode> => {
	for (const introSize of [0, 4]) {
		const length = (frame[introSize]! << 16) | (frame[introSize + 1]! << 8) | frame[introSize + 2]!
		if (length === frame.length - introSize - 3) {
			return decodeBinaryNode(Buffer.from(frame.subarray(introSize + 3)))
		}
	}

	throw new Error('unrecognised frame')
}

/** A real Signal peer with an outgoing session to the socket under test */
const makePeer = async (me: AuthenticationCreds, myKeys: SignalKeyStore, preKeyId: number) => {
	const creds = initAuthCreds()
	const keys = addTransactionCapability(memoryKeys(), logger, { maxCommitRetries: 1, delayBetweenTriesMs: 1 })
	const repository = DEFAULT_CONNECTION_CONFIG.makeSignalRepository({ creds, keys }, logger)
	const preKey = Curve.generateKeyPair()
	await myKeys.set({ 'pre-key': { [preKeyId]: preKey } })
	await repository.injectE2ESession({
		jid: ME_LID,
		session: {
			registrationId: me.registrationId,
			identityKey: generateSignalPubKey(me.signedIdentityKey.public),
			signedPreKey: {
				keyId: me.signedPreKey.keyId,
				publicKey: generateSignalPubKey(me.signedPreKey.keyPair.public),
				signature: me.signedPreKey.signature
			},
			preKey: { keyId: preKeyId, publicKey: generateSignalPubKey(preKey.public) }
		}
	})
	const encrypt = async (message: proto.IMessage): Promise<BinaryNode> => {
		const { type, ciphertext } = await repository.encryptMessage({ jid: ME_LID, data: encodeWAMessage(message) })
		return { tag: 'enc', attrs: { v: '2', type }, content: ciphertext }
	}

	return { repository, encrypt }
}

const answerTo = (sent: BinaryNode[], id: string) =>
	sent.filter(node => ['receipt', 'ack'].includes(node.tag) && node.attrs.id === id)

/** Delivers a stanza and returns the emitted message and every node sent back */
const receive = async (
	build: (peer: Awaited<ReturnType<typeof makePeer>>) => Promise<BinaryNode[]>
): Promise<{ messages: WAMessage[]; sent: BinaryNode[] }> => {
	const creds = initAuthCreds()
	creds.me = { id: ME_PN, lid: ME_LID, name: 'Me' }
	const keys = memoryKeys()
	const stanzas = await build(await makePeer(creds, keys, 1))
	const sock = makeWASocket({
		...DEFAULT_CONNECTION_CONFIG,
		logger,
		markOnlineOnConnect: false,
		auth: { creds, keys }
	})
	const ws = sock.ws as unknown as FakeSocketClient
	const sentNodes = () => Promise.all(ws.sent.map(decodeSentFrame))
	const messages: WAMessage[] = []
	sock.ev.on('messages.upsert', event => messages.push(...event.messages))

	try {
		for (const stanza of stanzas) {
			ws.emit('CB:message', stanza)
			// the answer is sent before the message is emitted, so leave time for both
			const deadline = Date.now() + 3000
			while (!answerTo(await sentNodes(), stanza.attrs.id!).length && Date.now() < deadline) {
				await new Promise(resolve => setTimeout(resolve, 10))
			}

			await new Promise(resolve => setTimeout(resolve, 50))
		}

		sock.ev.flush()
		return { messages, sent: await sentNodes() }
	} finally {
		await sock.end(undefined)
	}
}

/** Same shape as the stanza of a business AI agent, with other ids and content */
const bizBotStanza = (id: string, enc: BinaryNode, meta: Record<string, string> = {}): BinaryNode => ({
	tag: 'message',
	attrs: {
		from: BOT,
		type: 'text',
		id,
		sts: '1700000000000000',
		verified_name: '1',
		verified_level: 'unknown',
		notify: 'Business',
		sender_pn: BUSINESS_PN,
		t: '1700000000'
	},
	content: [
		enc,
		{ tag: 'bot', attrs: { biz_bot: '1' } },
		{ tag: 'meta', attrs: { from: BUSINESS_LID, target_chat_jid: BUSINESS_LID, ...meta } },
		{ tag: 'biz', attrs: {}, content: [{ tag: 'quality_control', attrs: { source_type: 'maiba' } }] }
	]
})

const directStanza = (id: string, enc: BinaryNode, type = 'text'): BinaryNode => ({
	tag: 'message',
	attrs: { from: BUSINESS_LID, type, id, sender_pn: BUSINESS_PN, notify: 'Business', t: '1700000000' },
	content: [enc]
})

describe('messages from a business AI agent', () => {
	it('decrypts the message into the business chat and answers the bot', async () => {
		const { messages, sent } = await receive(async peer => [
			bizBotStanza('BOT_1', await peer.encrypt({ conversation: 'hello from the agent' })),
			bizBotStanza('BOT_2', await peer.encrypt({ conversation: 'second' }))
		])

		expect(messages.map(m => m.message?.conversation)).toEqual(['hello from the agent', 'second'])
		expect(messages[0]!.key).toMatchObject({
			id: 'BOT_1',
			fromMe: false,
			remoteJid: BUSINESS_LID,
			remoteJidAlt: BUSINESS_PN,
			addressingMode: 'lid'
		})
		// a participant would make the chat look like a group
		expect(messages[0]!.key.participant).toBeFalsy()
		const answers = answerTo(sent, 'BOT_1')
		expect(answers).toHaveLength(1)
		expect(answers[0]!.tag).toBe('receipt')
		expect(answers[0]!.attrs.to).toBe(BOT)
		expect(answers[0]!.attrs.participant).toBeUndefined()
		// the bot id must not be looked up as a phone number
		expect(sent.filter(node => node.tag === 'iq' && node.attrs.xmlns === 'usync')).toHaveLength(0)
	})

	it.each([
		['our own business agent', { from: '123456789012345@lid' }],
		['a stanza without a target chat', { target_chat_jid: '' }]
	])('still rejects %s', async (_, meta) => {
		const { messages, sent } = await receive(async peer => [
			bizBotStanza('BOT_3', await peer.encrypt({ conversation: 'x' }), meta)
		])

		expect(messages).toHaveLength(0)
		expect(answerTo(sent, 'BOT_3')[0]!.attrs).toMatchObject({ to: BOT, error: '500' })
	})
})

describe('ordinary messages', () => {
	it.each<[string, string, proto.IMessage]>([
		['text', 'text', { conversation: 'hi' }],
		['image', 'media', { imageMessage: { mimetype: 'image/jpeg', caption: 'photo' } }],
		['audio', 'media', { audioMessage: { mimetype: 'audio/ogg; codecs=opus', ptt: true, seconds: 3 } }]
	])('receives a 1:1 %s message', async (_, type, content) => {
		const { messages, sent } = await receive(async peer => [directStanza('MSG_1', await peer.encrypt(content), type)])

		expect(messages).toHaveLength(1)
		expect(messages[0]!.message).toMatchObject(content)
		expect(messages[0]!.key).toMatchObject({ remoteJid: BUSINESS_LID, remoteJidAlt: BUSINESS_PN, fromMe: false })
		const answers = answerTo(sent, 'MSG_1')
		expect(answers).toHaveLength(1)
		expect(answers[0]!.tag).toBe('receipt')
		expect(answers[0]!.attrs.to).toBe(BUSINESS_LID)
	})

	it('receives a group message', async () => {
		const { messages, sent } = await receive(async peer => {
			const { ciphertext, senderKeyDistributionMessage } = await peer.repository.encryptGroupMessage({
				group: GROUP,
				meId: BUSINESS_LID,
				data: encodeWAMessage({ conversation: 'hi group' })
			})
			const keyMessage = await peer.encrypt({
				senderKeyDistributionMessage: {
					groupId: GROUP,
					axolotlSenderKeyDistributionMessage: senderKeyDistributionMessage
				}
			})
			return [
				{
					tag: 'message',
					attrs: {
						from: GROUP,
						participant: BUSINESS_LID,
						participant_pn: BUSINESS_PN,
						addressing_mode: 'lid',
						type: 'text',
						id: 'GROUP_1',
						t: '1700000000'
					},
					content: [keyMessage, { tag: 'enc', attrs: { v: '2', type: 'skmsg' }, content: ciphertext }]
				}
			]
		})

		expect(messages).toHaveLength(1)
		expect(messages[0]!.message?.conversation).toBe('hi group')
		expect(messages[0]!.key).toMatchObject({ remoteJid: GROUP, participant: BUSINESS_LID, participantAlt: BUSINESS_PN })
		expect(answerTo(sent, 'GROUP_1')[0]!.attrs).toMatchObject({ to: GROUP, participant: BUSINESS_LID })
	})
})
