package utb.fai;

import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;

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
        try(MqttClient client = new MqttClient(Config.BROKER, Config.CLIENT_ID)){
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            client.connect(options);
            System.out.println("Connected to broker! " + Config.BROKER);

            client.subscribe(Config.TOPIC_IN, (topic, msg) -> {
                MqttMessage mesg;
                String payld;
                byte[] payload = msg.getPayload();
                System.out.println("Message: " + new String(payload) + " from topic: " + topic);

                if(new String(payload).equals(Config.REQUEST_GET_HUMIDITY)){
                    mesg = new MqttMessage(Config.RESPONSE_HUMIDITY + ";" + Float.toString(humiditySensor.readRAWValue()).getBytes());
                    mesg.setQos(0);
                    mesg.setRetained(false);
                    client.publish(Config.TOPIC_OUT, mesg);
                }

                if(new String(payload).equals(Config.REQUEST_GET_STATUS)){
                    mesg = new MqttMessage(Config.RESPONSE_STATUS + ";" + Boolean.toString(irrigationSystem.isActive()).getBytes());
                    mesg.setQos(0);
                    mesg.setRetained(false);
                    client.publish(Config.TOPIC_OUT, mesg);
                }

                if(new String(payload).equals(Config.REQUEST_START_IRRIGATION)){
                    boolean isActive = irrigationSystem.isActive();
                    if(isActive){
                    
                    }
                    mesg = new MqttMessage();
                    mesg.setQos(0);
                    mesg.setRetained(false);
                    client.publish(Config.TOPIC_OUT, msg);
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
        
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }

}
