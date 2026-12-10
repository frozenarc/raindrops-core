/*
 * Copyright 2026 Manan V. Panchal
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.frozenarc.raindrops.core.engine;

import org.frozenarc.raindrops.core.amqp.AMQPException;
import org.frozenarc.raindrops.core.amqp.AMQPProps;
import org.frozenarc.raindrops.core.codec.EventCodec;
import org.frozenarc.raindrops.core.processor.Delivery;
import org.frozenarc.raindrops.core.processor.EventMeta;
import org.frozenarc.raindrops.core.processor.InProps;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;


/**
 * Runs the error processor on the consumer thread and always acks; error events are not stored by the receiver.
 * Author: mpanchal
 * Date: 24-11-2026 12:15
 */
public class ErrorHandler {

    private static final Logger log = LoggerFactory.getLogger(ErrorHandler.class);

    private final EventCodec eventCodec;

    public ErrorHandler(EventCodec eventCodec) {
        this.eventCodec = eventCodec;
    }

    public void handle(ProcessorDescriptor descriptor, byte[] event, AMQPProps props, Delivery delivery) {
        String ctx = ProcessorUtil.ctx(props, descriptor);
        try {
            String foreign = ProcessorUtil.foreignReason(props);
            if (foreign != null) {
                log.error("{} reason=\"{}\" event=foreign_event_rejected", ctx, foreign);
                return;
            }
            if (!descriptor.takes(props.type())) {
                log.error("{} event=unexpected_event_rejected", ctx);
                return;
            }
            List<Object> params = new ArrayList<>();
            params.add(eventCodec.decode(event, descriptor.eventParams().get(0).type()));
            if (descriptor.withInProps()) {
                params.add(inPropsOf(descriptor, props));
            }
            Object processor = ProcessorUtil.instantiate(descriptor.constructor(), descriptor.args());
            descriptor.on().invoke(processor, params.toArray());
            log.debug("{} event=error_processor_invoked", ctx);
        } catch (Exception ex) {
            log.error("{} event=error_processing_failed", ctx, ProcessorUtil.processorCause(ex));
        } finally {
            try {
                delivery.ack();
            } catch (AMQPException ex) {
                log.warn("{} event=ack_failed", ctx, ProcessorUtil.getRootCause(ex));
            }
        }
    }

    private static InProps inPropsOf(ProcessorDescriptor descriptor, AMQPProps props) {
        return new InProps(props.correlationId(),
                           descriptor.eventProcessor().name(),
                           Map.of(props.type(),
                                  new EventMeta(props.messageId(), props.type(), props.correlationId(),
                                                props.appId(), ProcessorUtil.emittedAt(props),
                                                ProcessorUtil.eventHeaders(props))));
    }
}
