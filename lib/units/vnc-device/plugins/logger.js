import syrup from '@devicefarmer/stf-syrup'
import logger from '../../../util/logger.js'
import wire from '../../../wire/index.js'
import wireutil from '../../../wire/util.js'
import push from '../../base-device/support/push.js'
import {DeviceLogMessage} from '../../../wire/wire.js'


export default syrup.serial()
    .dependency(push)
    .define((options, push) => {
    // Forward all logs
        logger.on('entry', entry => {
            push.send([
                wireutil.global,
                wireutil.pack(DeviceLogMessage, {
                    serial: options.serial,
                    timestamp: entry.timestamp / 1000,
                    priority: entry.priority,
                    tag: entry.tag,
                    pid: entry.pid,
                    message: entry.message,
                    identifier: entry.identifier
                }, wireutil.global)
                // wireutil.envelope(new wire.DeviceLogMessage(
                //     options.serial
                //     , entry.timestamp / 1000
                //     , entry.priority
                //     , entry.tag
                //     , entry.pid
                //     , entry.message
                //     , entry.identifier
                // ))
            ])
        })

        return logger
    })
