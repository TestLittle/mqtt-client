package utb.fai;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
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
        try(MqttClient client = new MqttClient("tcp://localhost:1883", "mqtt-client")){
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            System.out.println("Connecting to broker...");
            client.connect(options);
            System.out.println("Connected to broker! " + Config.BROKER);

            client.subscribe(Config.TOPIC_IN, (topic, msg) -> {
                byte[] payload = msg.getPayload();
                System.out.println("Message: " + new String(payload) + " from topic: " + topic);            
            });

            Thread t = new Thread(){
                public void run(){
                    while(true){
                        MqttMessage msg = new MqttMessage(Float.toString(humiditySensor.readRAWValue()).getBytes());
                        try {
                            client.publish(Config.TOPIC_OUT, msg);
                        } catch (MqttException e) {
                        }
                        try {
                            Thread.sleep(10000);
                        } catch (InterruptedException e) {
                        }
                    }
                }
            };

            client.setCallback(new MqttCallback() {
                @Override 
                public void messageArrived(String topic, MqttMessage message){
                    MqttMessage response;
                    String payload = new String(message.getPayload());
                    
                    if(payload.equals(Config.REQUEST_GET_HUMIDITY)){
                        response = new MqttMessage((Config.RESPONSE_HUMIDITY + ";" + Float.toString(humiditySensor.readRAWValue())).getBytes());
                        response.setQos(0);
                        response.setRetained(false);
                        try {
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                        }
                    }

                    if(payload.equals(Config.REQUEST_GET_STATUS)){
                        response = new MqttMessage((Config.RESPONSE_STATUS + ";" + Boolean.toString(irrigationSystem.isActive())).getBytes());
                        response.setQos(0);
                        response.setRetained(false);
                        try {
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                        }
                    }

                    if(payload.equals(Config.REQUEST_START_IRRIGATION)){
                        boolean isActive = irrigationSystem.isActive();
                        if(isActive){
                            
                        }
                        response = new MqttMessage();
                        response.setQos(0);
                        response.setRetained(false);
                        try {
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                        }
                    }
                }

                @Override
                public void connectionLost(Throwable cause) {
                    throw new UnsupportedOperationException("Unimplemented method 'connectionLost'");
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                    throw new UnsupportedOperationException("Unimplemented method 'deliveryComplete'");
                }
            });

            t.start();
            t.join();

            synchronized(client){
                client.wait();
            }
        }catch(MqttException e){
        
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }

}
