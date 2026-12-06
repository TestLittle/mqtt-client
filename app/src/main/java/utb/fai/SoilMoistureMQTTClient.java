package utb.fai;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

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
    //private MqttClient client;

    // API pro senzory a zavlazovaci system
    private HumiditySensor humiditySensor;
    private IrrigationSystem irrigationSystem;

    private ExecutorService executorService;
    private Future<?> irrigationTask;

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
        executorService = Executors.newFixedThreadPool(4);
        try(MqttClient client = new MqttClient(Config.BROKER, Config.CLIENT_ID)){
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            System.out.println("Connecting to broker...");
            client.connect(options);
            System.out.println("Connected to broker! " + Config.BROKER);

            client.subscribe(Config.TOPIC_IN, (topic, msg) -> {
                byte[] payload = msg.getPayload();
                System.out.println("Message: " + new String(payload) + " from topic: " + topic);            
            });

            Thread tAutomatic10s = new Thread(){
                public void run(){
                    while(true){
                        MqttMessage msg;
                        if(humiditySensor.hasFault()){
                            msg = new MqttMessage((Config.RESPONSE_FAULT + ";" + Config.RESPONSE_HUMIDITY_SENSOR).getBytes());
                        }else{
                            msg = new MqttMessage((Config.RESPONSE_HUMIDITY + ";" + Float.toString(humiditySensor.readRAWValue())).getBytes());
                        }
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
                        if(humiditySensor.hasFault()){
                            response = new MqttMessage((Config.RESPONSE_FAULT + ";" + Config.RESPONSE_HUMIDITY_SENSOR).getBytes());
                        }else{
                            response = new MqttMessage((Config.RESPONSE_HUMIDITY + ";" + Float.toString(humiditySensor.readRAWValue())).getBytes());
                        }
                        response.setQos(0);
                        response.setRetained(false);
                        try {
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                        }
                    }

                    if(payload.equals(Config.REQUEST_GET_STATUS)){
                        byte[] status;
                        if(irrigationSystem.hasFault()){
                            status = (Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_SYSTEM).getBytes();
                        }else{
                            status = (Config.RESPONSE_STATUS + ";" + (irrigationSystem.isActive() ? Config.RESPONSE_IRRIGATION_ON : Config.RESPONSE_IRRIGATION_OFF)).getBytes();
                        }
                        response = new MqttMessage(status);
                        response.setQos(1);
                        response.setRetained(false);
                        try {
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                        }
                    }

                    if(payload.equals(Config.REQUEST_START_IRRIGATION)){
                        if(irrigationSystem.hasFault()){
                            response = new MqttMessage((Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_SYSTEM).getBytes());
                            response.setQos(1);
                            response.setRetained(false);
                            try {
                                client.publish(Config.TOPIC_OUT, response);
                            } catch (MqttException e) {
                                e.printStackTrace();
                            }
                            return;
                        }

                        boolean isActive = irrigationSystem.isActive();
                        if(isActive){
                            if(irrigationTask != null && !irrigationTask.isDone()){
                                irrigationTask.cancel(true);
                            }
                        }else{
                            irrigationTask = executorService.submit(() -> {
                                irrigationSystem.activate();
                                while(true){
                                    MqttMessage msg = new MqttMessage((Config.RESPONSE_STATUS + ";" + Boolean.toString(irrigationSystem.isActive())).getBytes());
                                    try {
                                        client.publish(Config.TOPIC_OUT, msg);
                                    } catch (MqttException e) {
                                    }
                                    try {
                                        TimeUnit.SECONDS.sleep(30);
                                        irrigationSystem.deactivate();
                                    } catch (InterruptedException e) {
                                        System.out.println("Irrigation timer reset!");
                                    }
                                }
                            });
                            response = new MqttMessage((Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_ON).getBytes());
                            response.setQos(0);
                            response.setRetained(false);
                            try {
                                client.publish(Config.TOPIC_OUT, response);
                            } catch (MqttException e) {
                                e.printStackTrace();
                            }
                        }
                    }

                    if(payload.equals(Config.REQUEST_STOP_IRRIGATION)){
                        if(irrigationSystem.hasFault()){
                            response = new MqttMessage((Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_SYSTEM).getBytes());
                            response.setQos(1);
                            response.setRetained(false);
                            try {
                                client.publish(Config.TOPIC_OUT, response);
                            } catch (MqttException e) {
                                e.printStackTrace();
                            }
                            return;
                        }
                        boolean isActive = irrigationSystem.isActive();
                        if(isActive){
                            executorService.shutdownNow();
                            response = new MqttMessage((Config.RESPONSE_STATUS + ";" + Config.RESPONSE_IRRIGATION_ON).getBytes());
                            response.setQos(0);
                            response.setRetained(false);
                            try {
                                client.publish(Config.TOPIC_OUT, response);
                            } catch (MqttException e) {
                                e.printStackTrace();
                            }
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

            tAutomatic10s.start();
            tAutomatic10s.join();

            synchronized(client){
                client.wait();
            }
        }catch(MqttException e){
        
        } catch (InterruptedException e) {
            e.printStackTrace();
        }finally{
            executorService.shutdown(); // Disable new tasks from being submitted
            try {
                // Wait a while for existing tasks to terminate
                if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                    executorService.shutdownNow(); // Cancel currently executing tasks
                    // Wait a while for tasks to respond to being cancelled
                    if (!executorService.awaitTermination(60, TimeUnit.SECONDS))
                        System.err.println("Pool did not terminate");
                }
            } catch (InterruptedException ie) {
                // (Re-)Cancel if current thread also interrupted
                executorService.shutdownNow();
                // Preserve interrupt status
                Thread.currentThread().interrupt();
            }
        }
    }
}
