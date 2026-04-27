/**
* Copyright 2019 contains code contributed by Orange SA, authors: Denis Barbaron - Licensed under the Apache license 2.0
**/

import http, {type IncomingMessage} from 'http'
import util from 'util'
import Promise from 'bluebird'
import _ from 'lodash'
import postmanRequest from 'postman-request'
import {Adb} from '@u4/adbkit'
import {v4 as uuidv4} from 'uuid'
import logger from '../../util/logger.js'
import wireutil from '../../wire/util.js'
import {WireRouter} from '../../wire/router.js'
import datautil from '../../util/datautil.js'
import lifecycle from '../../util/lifecycle.js'
import cookieSession from './middleware/cookie-session.js'
import ip from './middleware/remote-ip.js'
import auth from './middleware/auth.js'
import * as jwtutil from '../../util/jwtutil.js'
import * as apiutil from '../../util/apiutil.js'
import {Server, Socket} from 'socket.io'
import db from '../../db/index.js'
import {type SocketWrapper} from '../../util/zmqutil.js'
import EventEmitter from 'events'

type WebsocketRequest = IncomingMessage & {
    ip?: string
    user?: any
    internalJwt?: string
}

type WebsocketSocket = Socket & {
    request: WebsocketRequest
}
import generateToken from '../api/helpers/generateToken.js'
import {
    UpdateAccessTokenMessage,
    DeleteUserMessage,
    DeviceChangeMessage,
    UserChangeMessage,
    GroupChangeMessage,
    DeviceGroupChangeMessage,
    GroupUserChangeMessage,
    DeviceLogMessage,
    DeviceIntroductionMessage,
    DeviceReadyMessage,
    DevicePresentMessage,
    DeviceAbsentMessage,
    InstalledApplications,
    JoinGroupMessage,
    JoinGroupByAdbFingerprintMessage,
    LeaveGroupMessage,
    DeviceStatusMessage,
    DeviceIdentityMessage,
    TransactionProgressMessage,
    TransactionDoneMessage,
    TransactionTreeMessage,
    DeviceLogcatEntryMessage,
    AirplaneModeEvent,
    BatteryEvent,
    GetServicesAvailabilityMessage,
    DeviceBrowserMessage,
    ConnectivityEvent,
    PhoneStateEvent,
    RotationEvent,
    CapabilitiesMessage,
    ReverseForwardsEvent,
    TemporarilyUnavailableMessage,
    UpdateRemoteConnectUrl,
    KeyDownMessage,
    KeyUpMessage,
    KeyPressMessage,
    AdbKeysUpdatedMessage,
    ShellCommandMessage,
    ShellKeepAliveMessage,
    TouchDownMessage,
    TouchMoveMessage,
    TouchMoveIosMessage,
    TapDeviceTreeElement,
    TouchUpMessage,
    TouchCommitMessage,
    TouchResetMessage,
    GestureStartMessage,
    GestureStopMessage,
    TypeMessage,
    RotateMessage,
    ChangeQualityMessage,
    AirplaneSetMessage,
    PasteMessage,
    CopyMessage,
    PhysicalIdentifyMessage,
    RebootMessage,
    AccountCheckMessage,
    AccountRemoveMessage,
    AccountAddMenuMessage,
    AccountAddMessage,
    AccountGetMessage,
    SdStatusMessage,
    RingerSetMessage,
    RingerGetMessage,
    WifiSetEnabledMessage,
    WifiGetStatusMessage,
    BluetoothSetEnabledMessage,
    BluetoothGetStatusMessage,
    BluetoothCleanBondedMessage,
    GroupMessage,
    OwnerMessage,
    UngroupMessage,
    GetIosTreeElements,
    InstallMessage,
    UninstallMessage,
    UninstallIosMessage,
    LaunchDeviceApp,
    GetInstalledApplications,
    KillDeviceApp,
    TerminateDeviceApp,
    GetAppAssetsList,
    GetAppAsset,
    GetAppHTML,
    GetAppInspectServerUrl,
    UnlockDeviceMessage,
    ForwardTestMessage,
    ForwardCreateMessage,
    ForwardRemoveMessage,
    LogcatStartMessage,
    LogcatStopMessage,
    ConnectStartMessage,
    ConnectStopMessage,
    BrowserOpenMessage,
    BrowserClearMessage,
    StoreOpenMessage,
    DashboardOpenMessage,
    ScreenCaptureMessage,
    FileSystemGetMessage,
    FileSystemListMessage
} from '../../wire/wire.js'
import AllModel from '../../db/models/all/index.js'
import UserModel from '../../db/models/user/index.js'
const request = Promise.promisifyAll(postmanRequest)
export default (async function(options: any) {
    const log = logger.createLogger('websocket')
    const server = http.createServer()

    const io = new Server(server, {
        serveClient: false,
        transports: ['websocket'],
        pingTimeout: 60000,
        pingInterval: 30000
    })

    const channelRouter = new EventEmitter()
    const {
        sub,
        subdev,
        push,
        pushdev
    } = await db.createZMQSockets({...options.endpoints}, log)
    await db.connect({push, pushdev, channelRouter})

    if (!sub) {
        throw new Error('Missing ZMQ sub socket')
    }

    const subSocket = sub

    ;[wireutil.global].forEach(function(channel) {
        log.info('Subscribing to permanent webosocket channel "%s"', channel)
        subSocket.subscribe(channel)
    })
    subSocket.on('message', function(channel: string, data: any) {
        channelRouter.emit(channel.toString(), channel, data)
    })

    io.use(cookieSession({
        name: options.ssid,
        keys: [options.secret]
    }))
    io.use(ip({
        trust: function() {
            return true
        }
    }))
    io.use(auth({secret: options.secret}))
    io.on('connection', function(socket: WebsocketSocket) {
        const req = socket.request as WebsocketRequest

        const {user} = req
        const channels: string[] = []

        user.ip = socket.handshake.query.uip || req.ip
        socket.emit('socket.ip', user.ip)
        function joinChannel(channel: string) {
            channels.push(channel)
            log.info('Subscribing to permanent websocket joinChannel channel "%s"', channel)
            channelRouter.on(channel, messageListener)
            subSocket.subscribe(channel)
        }
        function leaveChannel(channel: string) {
            _.pull(channels, channel)
            channelRouter.removeListener(channel, messageListener)
            subSocket.unsubscribe(channel)
        }

        const deviceIsOwned = (channel: string) => user?.ownedChannels?.has(channel)

        function trySendPush(args: any[]) {
            if (deviceIsOwned(args[0])) {
                return push!.send(args)
            }
        }

        function createKeyHandler(Klass: any) {
            return function(channel: string, data: any) {
                if (user?.ownedChannels?.has(channel)) {
                    push!.send([channel, wireutil.pack(Klass, {
                        key: data.key
                    })])
                }
            }
        }
        let disconnectSocket: (reason?: boolean) => void
        let messageListener = new WireRouter()
            .on(UpdateAccessTokenMessage, function(channel: string, message: UpdateAccessTokenMessage) {
                socket.emit('user.keys.accessToken.updated')
            })
            .on(DeleteUserMessage, function(channel: string, message: DeleteUserMessage) {
                disconnectSocket(true)
            })
            .on(DeviceChangeMessage, function(channel: string, message: DeviceChangeMessage) {
                if (message.device && message.device.group && user.groups.subscribed.indexOf(message.device.group.id) > -1) {
                    socket.emit('device.change', {
                        important: true,
                        data: {
                            serial: message.device.serial,
                            group: message.device.group
                        }
                    })
                }
                if (message.device && message.device.group && (user.groups.subscribed.indexOf(message.device.group.origin) > -1 ||
                user.groups.subscribed.indexOf((message as any).oldOriginGroupId) > -1)) {
                    socket.emit('user.settings.devices.' + message.action, message)
                }
            })
            .on(UserChangeMessage, function(channel: string, message: UserChangeMessage) {
                Promise.map(message.targets, function(target) {
                    socket.emit('user.' + target + '.users.' + message.action, message)
                })
            })
            .on(GroupChangeMessage, function(channel: string, message: GroupChangeMessage) {
                if (user.privilege === 'admin' ||
                (message.group && message.group.owner && user.email === message.group.owner.email) ||
                (message.group && !apiutil.isOriginGroup(message.group.class) &&
                            ((message as any).isChangedDates || (message as any).isChangedClass || (message as any).devices.length))) {
                    socket.emit('user.settings.groups.' + message.action, message)
                }
                if ((message as any).subscribers && (message as any).subscribers.indexOf(user.email) > -1) {
                    socket.emit('user.view.groups.' + message.action, message)
                }
            })
            .on(DeviceGroupChangeMessage, function(channel: string, message: DeviceGroupChangeMessage) {
                if (user.groups.subscribed.indexOf(message.id) > -1) {
                    if (message.group && user.groups.subscribed.indexOf(message.group.id) > -1) {
                        socket.emit('device.updateGroupDevice', {
                            important: true,
                            data: {
                                serial: message.serial,
                                group: message.group
                            }
                        })
                    }
                    else {
                        socket.emit('device.removeGroupDevices', {important: true, devices: [message.serial]})
                    }
                }
                else if (message.group && user.groups.subscribed.indexOf(message.group.id) > -1) {
                    socket.emit('device.addGroupDevices', {important: true, devices: [message.serial]})
                }
            })
            .on(GroupUserChangeMessage, function(channel: string, message: GroupUserChangeMessage) {
                if (message.users.indexOf(user.email) > -1) {
                    if ((message as any).isAdded) {
                        user.groups.subscribed = _.union(user.groups.subscribed, [message.id])
                        if (message.devices.length) {
                            socket.emit('device.addGroupDevices', {important: true, devices: message.devices})
                        }
                    }
                    else {
                        if (message.devices.length) {
                            socket.emit('device.removeGroupDevices', {important: true, devices: message.devices})
                        }
                        if (message.isDeletedLater) {
                            setTimeout(function() {
                                user.groups.subscribed = _.without(user.groups.subscribed, message.id)
                            }, 5000)
                        }
                        else {
                            user.groups.subscribed = _.without(user.groups.subscribed, message.id)
                        }
                    }
                }
            })
            .on(DeviceLogMessage, function(channel: string, message: DeviceLogMessage) {
                io.emit('logcat.log', message)
            })
            .on(DeviceIntroductionMessage, function(channel: string, message: DeviceIntroductionMessage) {
                if (message) {
                    io.emit('device.add', {
                        important: true,
                        data: {
                            serial: message.serial,
                            present: true,
                            provider: message.provider,
                            owner: null,
                            status: message.status,
                            ready: false,
                            reverseForwards: [],
                            group: (message as any).group
                        }
                    })
                }
            })
            .on(DeviceReadyMessage, function(channel: string, message: DeviceReadyMessage) {
                io.emit('device.change', {
                    important: true,
                    data: {
                        serial: message.serial,
                        channel: message.channel,
                        owner: null, // @todo Get rid of need to reset this here.
                        ready: true,
                        reverseForwards: [] // @todo Get rid of need to reset this here.
                    }
                })
            })
            .on(DevicePresentMessage, function(channel: string, message: DevicePresentMessage) {
                io.emit('device.change', {
                    important: true,
                    data: {
                        serial: message.serial,
                        present: true
                    }
                })
            })
            .on(DeviceAbsentMessage, function(channel: string, message: DeviceAbsentMessage) {
                io.emit('device.remove', {
                    important: true,
                    data: {
                        serial: message.serial,
                        present: false,
                        likelyLeaveReason: 'device_absent'
                    }
                })
            })
            .on(InstalledApplications, function(channel: string, message: InstalledApplications, data: any) {
                socket.emit('device.applications', {
                    important: true,
                    data: {
                        serial: message.serial,
                        applications: message.applications
                    }
                })
            })
            // @TODO refactore JoimGroupMessage route
            .on(JoinGroupMessage, function(channel: string, message: JoinGroupMessage) {
                AllModel.getInstalledApplications({serial: message.serial})
                    .then(applications => {
                        if (!user?.ownedChannels) {
                            user.ownedChannels = new Set()
                        }

                        if (message?.owner?.email === user?.email) {
                            if (applications) user.ownedChannels.add(applications.channel)
                        }
                        else if (applications && user.ownedChannels.has(applications.channel)) {
                            user.ownedChannels.delete(applications.channel)
                        }

                        socket.emit(`device.application-${message.serial}`, {
                            applications: applications
                        })
                        socket.emit('device.change', {
                            important: true,
                            data: datautil.applyOwner({
                                serial: message.serial,
                                owner: message.owner,
                                likelyLeaveReason: 'owner_change',
                                usage: message.usage,
                                applications: applications
                            }, user)
                        })
                    })
                    .catch((err: any) => {
                        socket.emit('device.change', {
                            important: true,
                            data: datautil.applyOwner({
                                serial: message.serial,
                                owner: message.owner,
                                likelyLeaveReason: 'owner_change',
                                usage: message.usage
                            }, user)
                        })
                    })
            })
            .on(JoinGroupByAdbFingerprintMessage, function(channel: string, message: JoinGroupByAdbFingerprintMessage) {
                socket.emit('user.keys.adb.confirm', {
                    title: message.comment,
                    fingerprint: message.fingerprint
                })
            })
            .on(LeaveGroupMessage, function(channel: string, message: LeaveGroupMessage) {
                io.emit('device.change', {
                    important: true,
                    data: datautil.applyOwner({
                        serial: message.serial,
                        owner: null,
                        likelyLeaveReason: message.reason
                    }, user)
                })
            })
            .on(DeviceStatusMessage, function(channel: string, message: DeviceStatusMessage) {
                (message as any).likelyLeaveReason = 'status_change'
                io.emit('device.change', {
                    important: true,
                    data: message
                })
            })
            .on(DeviceIdentityMessage, function(channel: string, message: DeviceIdentityMessage) {
                datautil.applyData(message)
                io.emit('device.change', {
                    important: true,
                    data: message
                })
            })
            .on(TransactionProgressMessage, function(channel: string, message: TransactionProgressMessage) {
                socket.emit('tx.progress', channel.toString(), message)
            })
            .on(TransactionDoneMessage, function(channel: string, message: TransactionDoneMessage) {
                socket.emit('tx.done', channel.toString(), message)
            })
            .on(TransactionTreeMessage, function(channel: string, message: TransactionTreeMessage) {
                socket.emit('tx.tree', channel.toString(), message)
            })
            .on(DeviceLogcatEntryMessage, function(channel: string, message: DeviceLogcatEntryMessage) {
                socket.emit('logcat.entry', message)
            })
            .on(AirplaneModeEvent, function(channel: string, message: AirplaneModeEvent) {
                io.emit('device.change', {
                    important: true,
                    data: {
                        serial: message.serial,
                        airplaneMode: message.enabled
                    }
                })
            })
            .on(BatteryEvent, function(channel: string, message: BatteryEvent) {
                let {serial} = message
                delete (message as any).serial
                io.emit('device.change', {
                    important: false,
                    data: {
                        serial: serial,
                        battery: message
                    }
                })
            })
            .on(GetServicesAvailabilityMessage, function(channel: string, message: GetServicesAvailabilityMessage) {
                let serial = message.serial
                delete (message as any).serial
                io.emit('device.change', {
                    important: true,
                    data: {
                        serial: serial,
                        service: message
                    }
                })
            })
            .on(DeviceBrowserMessage, function(channel: string, message: DeviceBrowserMessage) {
                let {serial} = message
                delete (message as any).serial
                io.emit('device.change', {
                    important: true,
                    data: datautil.applyBrowsers({
                        serial: serial,
                        browser: message
                    })
                })
            })
            .on(ConnectivityEvent, function(channel: string, message: ConnectivityEvent) {
                let {serial} = message
                delete (message as any).serial
                io.emit('device.change', {
                    important: false,
                    data: {
                        serial: serial,
                        network: message
                    }
                })
            })
            .on(PhoneStateEvent, function(channel: string, message: PhoneStateEvent) {
                let {serial} = message
                delete (message as any).serial
                io.emit('device.change', {
                    important: false,
                    data: {
                        serial: serial,
                        network: message
                    }
                })
            })
            .on(RotationEvent, function(channel: string, message: RotationEvent) {
                socket.emit('device.change', {
                    important: false,
                    data: {
                        serial: message.serial,
                        display: {
                            rotation: message.rotation
                        }
                    }
                })
            })
            .on(CapabilitiesMessage, function(channel: string, message: CapabilitiesMessage) {
                socket.emit('device.change', {
                    important: false,
                    data: {
                        serial: message.serial,
                        capabilities: {
                            hasTouch: message.hasTouch,
                            hasCursor: message.hasCursor
                        }
                    }
                })
            })
            .on(ReverseForwardsEvent, function(channel: string, message: ReverseForwardsEvent) {
                socket.emit('device.change', {
                    important: false,
                    data: {
                        serial: message.serial,
                        reverseForwards: message.forwards
                    }
                })
            })
            .on(TemporarilyUnavailableMessage, function(channel: string, message: TemporarilyUnavailableMessage) {
                socket.emit('temporarily-unavailable', {
                    data: {
                        removeConnectUrl: (message as any).removeConnectUrl
                    }
                })
            })
            .on(UpdateRemoteConnectUrl, function(channel: string, message: UpdateRemoteConnectUrl) {
                socket.emit('device.change', {
                    important: true,
                    data: {
                        serial: message.serial
                    }
                })
            })
            .handler()
        channelRouter.on(wireutil.global, messageListener)
        // User's private group
        joinChannel(user.group)
        new Promise(function(resolve) {
            disconnectSocket = resolve
            socket.on('disconnect', resolve)
                // Global messages for all clients using socket.io
                //
                // Device note
                .on('device.note', function(data) {
                    return AllModel
                        .setDeviceNote(data.serial, data.note)
                        .then(function() {
                            return AllModel.loadDevice(user.groups.subscribed, data.serial)
                        })
                        .then(function(device) {
                            if (device) {
                                io.emit('device.change', {
                                    important: true,
                                    data: {
                                        serial: device.serial,
                                        notes: device.notes
                                    }
                                })
                            }
                        })
                })
                // Client specific messages
                //
                // Settings
                .on('user.settings.update', function(data) {
                    if (data.alertMessage === undefined) {
                        UserModel.updateUserSettings(user.email, data)
                    }
                    else {
                        UserModel.updateUserSettings(apiutil.STF_ADMIN_EMAIL, data)
                    }
                })
                .on('user.settings.reset', function() {
                    UserModel.resetUserSettings(user.email)
                })
                .on('user.keys.accessToken.generate', async(data) => {
                    const {title} = data
                    const token = generateToken(user, options.secret)
                    await AllModel
                        .saveUserAccessToken(user.email, {
                            title: title,
                            id: token.id,
                            jwt: token.jwt
                        })
                    socket.emit('user.keys.accessToken.generated', {
                        title: title,
                        token: token.jwt
                    })
                })
                .on('user.keys.accessToken.remove', function(data) {
                    const isAdmin = user.privilege === apiutil.ADMIN
                    const email = (isAdmin ? data.email : null) || user.email
                    return AllModel
                        .removeUserAccessToken(email, data.title)
                        .then(function() {
                            socket.emit('user.keys.accessToken.updated')
                        })
                })
                .on('user.keys.adb.add', function(data) {
                    return (Adb.util as any).parsePublicKey(data.key)
                        .then(function(key: any) {
                            return UserModel.lookupUsersByAdbKey(key.fingerprint)
                                .then(function(keys) {
                                    return keys
                                })
                                .then(function(users) {
                                    if (users.length) {
                                        throw new AllModel.DuplicateSecondaryIndexError()
                                    }
                                    else {
                                        return UserModel.insertUserAdbKey(user.email, {
                                            title: data.title,
                                            fingerprint: key.fingerprint
                                        })
                                    }
                                })
                                .then(function() {
                                    socket.emit('user.keys.adb.added', {
                                        title: data.title,
                                        fingerprint: key.fingerprint
                                    })
                                })
                        })
                        .then(function() {
                            push.send([
                                wireutil.global,
                                wireutil.pack(AdbKeysUpdatedMessage, AdbKeysUpdatedMessage.create())
                            ])
                        })
                        .catch(function(err: any) {
                            socket.emit('user.keys.adb.error', {
                                message: err.message
                            })
                        })
                })
                .on('user.keys.adb.accept', function(data) {
                    return UserModel.lookupUsersByAdbKey(data.fingerprint)
                        .then(function(keys) {
                            return keys
                        })
                        .then(function(users) {
                            if (users.length) {
                                throw new AllModel.DuplicateSecondaryIndexError()
                            }
                            else {
                                return UserModel.insertUserAdbKey(user.email, {
                                    title: data.title,
                                    fingerprint: data.fingerprint
                                })
                            }
                        })
                        .then(function() {
                            socket.emit('user.keys.adb.added', {
                                title: data.title,
                                fingerprint: data.fingerprint
                            })
                        })
                        .then(function() {
                            push.send([
                                user.group,
                                wireutil.pack(AdbKeysUpdatedMessage, AdbKeysUpdatedMessage.create())
                            ])
                        })
                        .catch(function(err: any) {
                            if (err instanceof AllModel.DuplicateSecondaryIndexError) {
                                return
                            }
                            throw err
                        })
                })
                .on('user.keys.adb.remove', function(data) {
                    return UserModel
                        .deleteUserAdbKey(user.email, data.fingerprint)
                        .then(function() {
                            socket.emit('user.keys.adb.removed', data)
                        })
                })
                .on('shell.settings.execute', function(data) {
                    let command = data.command
                    AllModel.loadDevices().then((devices: any) => {
                        devices.forEach((device: any) => {
                            push.send([
                                device.channel,
                                wireutil.pack(ShellCommandMessage, ShellCommandMessage.create({
                                    command: command,
                                    timeout: 10000
                                }))
                            ])
                        })
                    })
                // TODO: support response
                // joinChannel(responseChannel)
                // push.send([
                //  channel
                //  , wireutil.transaction(
                //    responseChannel
                //    , new wire.ShellCommandMessage(data)
                //  )
                // ])
                })
                // Touch events
                .on('input.touchDown', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(TouchDownMessage, TouchDownMessage.create({seq: data.seq, contact: data.contact, x: data.x, y: data.y, pressure: data.pressure}))
                    ])
                })
                .on('input.touchMove', function(channel, data) {
                    try {
                        trySendPush([
                            channel,
                            wireutil.pack(TouchMoveMessage, TouchMoveMessage.create({seq: data.seq, contact: data.contact, x: data.x, y: data.y, pressure: data.pressure}))
                        ])
                    }
                    catch (/** @type {any} */ err) {
                    // workaround for https://github.com/openstf/stf/issues/1180
                        log.error(`input.touchMove had an error: ${(err as any).stack}`)
                    }
                })
                .on('input.touchMoveIos', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(TouchMoveIosMessage, TouchMoveIosMessage.create({toX: data.toX, toY: data.toY, fromX: data.fromX, fromY: data.fromY, duration: data.duration || 0}))
                    ])
                })
                .on('tapDeviceTreeElement', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(TapDeviceTreeElement, TapDeviceTreeElement.create({label: data.label}))
                    ])
                })
                .on('input.touchUp', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(TouchUpMessage, TouchUpMessage.create({seq: data.seq, contact: data.contact}))
                    ])
                })
                .on('input.touchCommit', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(TouchCommitMessage, TouchCommitMessage.create({seq: data.seq}))
                    ])
                })
                .on('input.touchReset', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(TouchResetMessage, TouchResetMessage.create({seq: data.seq}))
                    ])
                })
                .on('input.gestureStart', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(GestureStartMessage, GestureStartMessage.create({seq: data.seq}))
                    ])
                })
                .on('input.gestureStop', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(GestureStopMessage, GestureStopMessage.create({seq: data.seq}))
                    ])
                })
                // Key events
                .on('input.keyDown', createKeyHandler(KeyDownMessage))
                .on('input.keyUp', createKeyHandler(KeyUpMessage))
                .on('input.keyPress', createKeyHandler(KeyPressMessage))
                .on('input.type', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(TypeMessage, TypeMessage.create({text: data.text}))
                    ])
                })
                .on('display.rotate', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(RotateMessage, RotateMessage.create({rotation: data.rotation}))
                    ])
                })
                .on('quality.change', function(channel, data) {
                    trySendPush([
                        channel,
                        wireutil.pack(ChangeQualityMessage, ChangeQualityMessage.create({quality: data.quality}))
                    ])
                })
                // Transactions
                .on('airplane.set', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, AirplaneSetMessage, AirplaneSetMessage.create(data))
                    ])
                })
                .on('clipboard.paste', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, PasteMessage, PasteMessage.create({text: data.text}))
                    ])
                })
                .on('clipboard.copy', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, CopyMessage, CopyMessage.create())
                    ])
                })
                .on('clipboard.copyIos', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, CopyMessage, CopyMessage.create())
                    ])
                })
                .on('device.identify', function(channel, responseChannel) {
                    trySendPush([
                        channel,
                        wireutil.transaction(responseChannel, PhysicalIdentifyMessage, PhysicalIdentifyMessage.create())
                    ])
                })
                .on('device.reboot', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, RebootMessage, RebootMessage.create())
                    ])
                })
                .on('device.rebootIos', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, RebootMessage, RebootMessage.create())
                    ])
                })
                .on('account.check', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, AccountCheckMessage, AccountCheckMessage.create(data))
                    ])
                })
                .on('account.remove', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, AccountRemoveMessage, AccountRemoveMessage.create(data))
                    ])
                })
                .on('account.addmenu', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, AccountAddMenuMessage, AccountAddMenuMessage.create())
                    ])
                })
                .on('account.add', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, AccountAddMessage, AccountAddMessage.create({user: data.user, password: data.password}))
                    ])
                })
                .on('account.get', function(channel, responseChannel, data) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, AccountGetMessage, AccountGetMessage.create(data))
                    ])
                })
                .on('sd.status', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, SdStatusMessage, SdStatusMessage.create())
                    ])
                })
                .on('ringer.set', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, RingerSetMessage, RingerSetMessage.create({mode: data.mode}))
                    ])
                })
                .on('ringer.get', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, RingerGetMessage, RingerGetMessage.create())
                    ])
                })
                .on('wifi.set', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, WifiSetEnabledMessage, WifiSetEnabledMessage.create({enabled: data.enabled}))
                    ])
                })
                .on('wifi.get', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, WifiGetStatusMessage, WifiGetStatusMessage.create())
                    ])
                })
                .on('bluetooth.set', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, BluetoothSetEnabledMessage, BluetoothSetEnabledMessage.create({enabled: data.enabled}))
                    ])
                })
                .on('bluetooth.get', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, BluetoothGetStatusMessage, BluetoothGetStatusMessage.create())
                    ])
                })
                .on('bluetooth.cleanBonds', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, BluetoothCleanBondedMessage, BluetoothCleanBondedMessage.create())
                    ])
                })
                .on('group.invite', async(channel, responseChannel, data) => {
                    joinChannel(responseChannel)
                    const keys = await UserModel.getUserAdbKeys(user.email)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, GroupMessage, GroupMessage.create({
                            owner: OwnerMessage.create({email: user.email, name: user.name, group: user.group}),
                            timeout: data.timeout || undefined,
                            requirements: wireutil.toDeviceRequirements(data.requirements),
                            keys: keys.map((key: any) => key.fingerprint)
                        }))
                    ])
                })
                .on('group.kick', function(channel, responseChannel, data) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, UngroupMessage, UngroupMessage.create({requirements: wireutil.toDeviceRequirements(data.requirements)}))
                    ])
                })
                .on('getTreeElementsIos', function(channel, responseChannel) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, GetIosTreeElements, GetIosTreeElements.create())
                    ])
                })
                .on('tx.cleanup', function(channel) {
                    leaveChannel(channel)
                })
                .on('tx.punch', function(channel) {
                    joinChannel(channel)
                    socket.emit('tx.punch', channel)
                })
                .on('shell.command', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ShellCommandMessage, ShellCommandMessage.create(data))
                    ])
                })
                .on('shell.keepalive', function(channel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    push.send([
                        channel,
                        wireutil.pack(ShellKeepAliveMessage, ShellKeepAliveMessage.create(data))
                    ])
                })
                .on('device.install', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    const installFlags = ['-r']
                    const isApi = false
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, InstallMessage, InstallMessage.create({href: data.href, launch: data.launch === true, isApi: isApi, manifest: JSON.stringify(data.manifest), installFlags: installFlags, jwt: req.internalJwt}))
                    ])
                })
                .on('device.installIos', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    const isApi = false
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, InstallMessage, InstallMessage.create({href: data.href, launch: data.launch === true, isApi: isApi, manifest: JSON.stringify(data.manifest), jwt: req.internalJwt}))
                    ])
                })
                .on('device.uninstall', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, UninstallMessage, UninstallMessage.create(data))
                    ])
                })
                .on('device.uninstallIos', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.pack(UninstallIosMessage, UninstallIosMessage.create({packageName: data.packageName}))
                    ])
                })
                .on('device.launchApp', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, LaunchDeviceApp, LaunchDeviceApp.create({pkg: data.pkg}))
                    ])
                })
                .on('device.getApps', _.debounce(async(channel, responseChannel) => {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, GetInstalledApplications, GetInstalledApplications.create())
                    ])
                }, 500))
                .on('app.kill', async(channel, responseChannel, data) => {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(
                            responseChannel,
                            data?.force ? KillDeviceApp : TerminateDeviceApp,
                            data?.force ? KillDeviceApp.create() : TerminateDeviceApp.create()
                        )
                    ])
                })
                .on('app.getAssetList', async(channel, responseChannel) => {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, GetAppAssetsList, GetAppAssetsList.create())
                    ])
                })
                .on('app.getAsset', async(channel, responseChannel, data) => {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, GetAppAsset, GetAppAsset.create({url: data.url}))
                    ])
                })
                .on('app.getAppHTML', async(channel, responseChannel) => {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, GetAppHTML, GetAppHTML.create())
                    ])
                })
                .on('app.getInspectServerUrl', async(channel, responseChannel) => {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, GetAppInspectServerUrl, GetAppInspectServerUrl.create())
                    ])
                })
                .on('device.unlockDevice', function(channel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    push.send([
                        channel,
                        wireutil.pack(UnlockDeviceMessage, UnlockDeviceMessage.create())
                    ])
                })
                .on('storage.upload', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    request
                        .postAsync({
                            url: util.format('%sapi/v1/resources?channel=%s', options.storageUrl, responseChannel),
                            json: true,
                            body: {
                                url: data.url
                            }
                        })
                        .catch(function(err: any) {
                            log.error(`Storage upload had an error: ${err.stack}`)
                            leaveChannel(responseChannel)
                            socket.emit('tx.cancel', responseChannel, {
                                success: false,
                                data: 'fail_upload'
                            })
                        })
                })
                .on('forward.test', function(channel, responseChannel, data) {
                    joinChannel(responseChannel)
                    if (!data.targetHost || data.targetHost === 'localhost') {
                        data.targetHost = user.ip
                    }
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ForwardTestMessage, ForwardTestMessage.create(data))
                    ])
                })
                .on('forward.create', function(channel, responseChannel, data) {
                    if (!data.targetHost || data.targetHost === 'localhost') {
                        data.targetHost = user.ip
                    }
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ForwardCreateMessage, ForwardCreateMessage.create(data))
                    ])
                })
                .on('forward.remove', function(channel, responseChannel, data) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ForwardRemoveMessage, ForwardRemoveMessage.create(data))
                    ])
                })
                .on('logcat.start', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    // #455 and #459
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, LogcatStartMessage, LogcatStartMessage.create({filters: data.filters || []}))
                    ])
                })
                .on('logcat.startIos', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, LogcatStartMessage, LogcatStartMessage.create({filters: data.filters || []}))
                    ])
                })
                .on('logcat.stop', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, LogcatStopMessage, LogcatStopMessage.create())
                    ])
                })
                .on('logcat.stopIos', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, LogcatStopMessage, LogcatStopMessage.create())
                    ])
                })
                .on('connect.start', function(channel, responseChannel) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ConnectStartMessage, ConnectStartMessage.create())
                    ])
                })
                .on('connect.startIos', function(channel, responseChannel) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ConnectStartMessage, ConnectStartMessage.create())
                    ])
                })
                .on('connect.stop', function(channel, responseChannel) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ConnectStopMessage, ConnectStopMessage.create())
                    ])
                })
                .on('browser.open', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, BrowserOpenMessage, BrowserOpenMessage.create(data))
                    ])
                })
                .on('browser.openIos', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, BrowserOpenMessage, BrowserOpenMessage.create(data))
                    ])
                })
                .on('browser.clear', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, BrowserClearMessage, BrowserClearMessage.create(data))
                    ])
                })
                .on('store.open', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, StoreOpenMessage, StoreOpenMessage.create())
                    ])
                })
                .on('store.openIos', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, StoreOpenMessage, StoreOpenMessage.create())
                    ])
                })
                .on('settings.open', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    push.send([
                        channel,
                        wireutil.pack(DashboardOpenMessage, DashboardOpenMessage.create())
                    ])
                })
                .on('screen.capture', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ScreenCaptureMessage, ScreenCaptureMessage.create({jwt: req.internalJwt || ''}))
                    ])
                })
                .on('screen.captureIos', function(channel, responseChannel) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, ScreenCaptureMessage, ScreenCaptureMessage.create({jwt: req.internalJwt || ''}))
                    ])
                })
                .on('fs.retrieve', function(channel, responseChannel, data) {
                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, FileSystemGetMessage, FileSystemGetMessage.create({file: data.file, jwt: req.internalJwt || ''}))
                    ])
                })
                .on('fs.list', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, FileSystemListMessage, FileSystemListMessage.create({dir: data.dir}))
                    ])
                })
                .on('fs.listIos', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, FileSystemListMessage, FileSystemListMessage.create({dir: data.dir}))
                    ])
                })
                .on('fs.retrieveIos', function(channel, responseChannel, data) {
                    if (!deviceIsOwned(channel)) {
                        return
                    }

                    joinChannel(responseChannel)
                    push.send([
                        channel,
                        wireutil.transaction(responseChannel, FileSystemGetMessage, FileSystemGetMessage.create({file: data.file, jwt: req.internalJwt || ''}))
                    ])
                })
                .on('policy.accept', function(data) {
                    UserModel.acceptPolicy(user.email)
                })
        })
            .finally(function() {
            // Clean up all listeners and subscriptions
                channelRouter.removeListener(wireutil.global, messageListener)
                channels.forEach(function(channel) {
                    channelRouter.removeListener(channel, messageListener)
                    subSocket.unsubscribe(channel)
                })
                socket.disconnect(true)
            })
            .catch(function(err: any) {
                log.error(`Client had an error, disconnecting due to probable loss of integrity: ${err.stack}`)
            })
    })
    lifecycle.observe(function() {
        [push!, pushdev!, sub!, subdev!].forEach(function(sock) {
            try {
                sock.close()
            }
            catch (err) {
                // No-op
            }
        })
    })
    server.listen(options.port)
    log.info(`Listening on port websockets ${options.port}`)
})
