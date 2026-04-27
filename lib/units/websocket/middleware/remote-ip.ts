import type {IncomingMessage} from 'http'
import proxyaddr from 'proxy-addr'
import {Socket} from 'socket.io'

type WebsocketRequest = IncomingMessage & {
    ip?: string
}

export default (function(options: {trust: any}) {
    return function(socket: Socket, next: () => void) {
        const req = socket.request as WebsocketRequest
        req.ip = proxyaddr(req, options.trust)
        next()
    }
})
