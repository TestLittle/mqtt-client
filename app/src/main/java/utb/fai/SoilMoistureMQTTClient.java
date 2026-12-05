package utb.fai;

import org.eclipse.paho.client.mqttv3.MqttClient;
import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;

/**
 * Trida MQTT klienta pro mereni vhlkosti pudy a rizeni zavlazovaciho systemu. 
 * 
 * V teto tride implementuje MQTT klienta
 */
public class SoilMoistureMQTTClient {

    // MQTT klient pro komunikaci s brokerem
    private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    /**
     * Vytvori instacni tridy MQTT klienta pro mereni vhlkosti pudy a rizeni
     * zavlazovaciho systemu
     * 
     * @param sensor     Senzor vlhkosti
     * @param irrigation Zarizeni pro zavlahu pudy
     */
    public SoilMoistureMQTTClient(HumiditySensor sensor, IrrigationSystem irrigation) {
        this.humiditySensor = sensor;
        this.irrigationSystem = irrigation;
    }

    /**
     * Metoda pro spusteni klienta
     */
    public void start() {
        try(MqttClient client = new MqttClient(BROKER, CLIENT_ID)){
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            client.connect(options);
            System.out.println("Connected to broker!");

            client.subscribe(TOPIC_IN, (topic, msg) -> {
                byte[] payload = msg.getBytes();
                System.out.println("Message: " + new String(payload) + " from topic: " + topic);
                if(new String(payload).equals(REQUEST_GET_HUMIDITY)){
                    MqttMessage msg = new MqttMessage(humiditySensor.readRAWValue().getBytes());
                    msg.setQos(0);
                    msg.setRetained(false);
                    client.publish(TOPIC_OUT, msg);
                }

                if(new String(payload).equals(REQUEST_GET_STATUS)){
                    MqttMessage msg = new MqttMessage(irrigationSystem.isActive().getBytes());
                    msg.setQos(0);
                    msg.setRetained(false);
                    client.publish(TOPIC_OUT, msg);
                }

                if(new String(payload).equals(REQUEST_START_IRRIGATION)){
                    bool isActive = irrigationSystem.isActive();
                    if(isActive){
                    
                    }
                    MqttMessage msg = new MqttMessage();
                    msg.setQos(0);
                    msg.setRetained(false);
                    client.publish(TOPIC_OUT, msg);
                }
                try{
                    while(true){

                    }
                }catch(Exception e){

                }
            });

            synchronized(client){
                client.wait();
            }
        }catch(MqttException e){
        
        }
    }

}
