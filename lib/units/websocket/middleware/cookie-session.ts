import cookieSession from 'cookie-session'
import {Socket} from 'socket.io'

export default (function(options: any) {
    const session = cookieSession(options)
    return function(socket: Socket, next: (err?: any) => void) {
        const req = socket.request as any
        const res = {} as any
        session(req, res, next)
    }
})
