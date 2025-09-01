package pe.ffernacu.app.event.impl;

import lombok.extern.slf4j.Slf4j;
import org.springframework.context.annotation.Bean;
import org.springframework.messaging.Message;
import org.springframework.stereotype.Component;
import pe.ffernacu.app.event.KafkaListener;
import pe.ffernacu.domain.avro.EventPublisherExecution;

import java.nio.ByteBuffer;
import java.util.function.Consumer;

@Slf4j
@Component
public class KafkaListenerImpl implements KafkaListener {

    @Bean
    @Override
    public Consumer<Message<byte[]>> consumer() {
        return (Message<byte[]> msg) ->{
            try{
                log.info("bytes recibidos: {}",msg);
                var eventPublisherExecution= EventPublisherExecution
                        .fromByteBuffer(ByteBuffer.wrap(msg.getPayload()));
                log.info("mensaje recibido: {}",eventPublisherExecution);
            }
            catch (Exception ex){
                throw new RuntimeException();
            }
        };
    }
}
