import type {IncomingMessage} from 'http'
import dbapi from '../../../db/api.js'
import * as jwtutil from '../../../util/jwtutil.js'
import logger from '../../../util/logger.js'
import {Socket} from 'socket.io'

type WebsocketRequest = IncomingMessage & {
    internalJwt?: string
    user?: any
}

export default (function(options: {secret: string}) {
    const log = logger.createLogger('websocket')
    return function(socket: Socket, next: (err?: Error) => void) {
        try {
            const req = socket.request as WebsocketRequest
            const tokenRaw = socket.handshake.auth.token
            const token = jwtutil.decode(tokenRaw, options.secret)
            req.internalJwt = tokenRaw
            return !token?.email ? next(new Error('Invalid user')) : dbapi.loadUser(token.email)
                .then(function(user) {
                    if (user) {
                        req.user = user
                        return next()
                    }
                    else {
                        return next(new Error('Invalid user'))
                    }
                })
                .catch((e) => {
                    log.error(`Load user error: ${e}`)
                    return next(new Error('Unknown error'))
                })
        }
        catch (e) {
            log.error(`JWT decode error: ${e}`)
            return next(new Error('Missing authorization token'))
        }
    }
})
