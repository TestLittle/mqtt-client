package utb.fai;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallback;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;

import utb.fai.API.HumiditySensor;
import utb.fai.API.IrrigationSystem;
import utb.fai.Types.FaultType;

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

    private ScheduledExecutorService executorService;
    private ExecutorService publishExecutorService;
    private Future<?> irrigationTask;
    private final Object irrigationLock = new Object();
    private long irrigationIndex = 0;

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
        executorService = Executors.newScheduledThreadPool(4);
        publishExecutorService = Executors.newFixedThreadPool(4);
        try(MqttClient client = new MqttClient(Config.BROKER, Config.CLIENT_ID)){
            MqttConnectOptions options = new MqttConnectOptions();
            options.setCleanSession(true);
            options.setAutomaticReconnect(true);
            System.out.println("Connecting to broker...");
            client.connect(options);
            System.out.println("Connected to broker! " + Config.BROKER);

            executorService.scheduleAtFixedRate(() -> {
                MqttMessage msg;
                float humidity = humiditySensor.readRAWValue();
                if(humiditySensor.hasFault()){
                    msg = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.HUMIDITY_SENSOR_FAULT).getBytes());
                }else{
                    msg = new MqttMessage((Config.RESPONSE_HUMIDITY + ";" + Float.toString(humidity)).getBytes());
                }

                try {
                    client.publish(Config.TOPIC_OUT, msg);
                } catch (MqttException e) {
                    e.printStackTrace();
                }
            }, 0, 10, TimeUnit.SECONDS);

            client.setCallback(new MqttCallback() {
                @Override 
                public void messageArrived(String topic, MqttMessage message){
                    String payload = new String(message.getPayload());
                    System.out.println("Received: Topic=" + topic + ", Payload="+payload);
                    
                    if(payload.equals(Config.REQUEST_GET_HUMIDITY)){
                        MqttMessage response;
                        float humidityValue = humiditySensor.readRAWValue();
                        if(humiditySensor.hasFault()){
                            response = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.HUMIDITY_SENSOR_FAULT).getBytes());
                        }else{
                            response = new MqttMessage((Config.RESPONSE_HUMIDITY + ";" + Float.toString(humidityValue)).getBytes());
                        }
                        response.setQos(0);
                        response.setRetained(false);
                        publishExecutorService.execute(() ->{
                            try {
                                System.out.println("Before publish: " + payload);
                                client.publish(Config.TOPIC_OUT, response);
                                System.out.println("After publish: " + payload);
                            } catch (MqttException e) {
                                e.printStackTrace();
                            }
                        });
                    }

                    if(payload.equals(Config.REQUEST_GET_STATUS)){
                        synchronized(irrigationLock){
                            MqttMessage response;
                            byte[] status;
                            if(irrigationSystem.hasFault()){
                                status = (Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes();
                            }else{
                                status = (Config.RESPONSE_STATUS + ";" + (irrigationSystem.isActive() ? Config.RESPONSE_IRRIGATION_ON : Config.RESPONSE_IRRIGATION_OFF)).getBytes();
                            }
                            response = new MqttMessage(status);
                            response.setQos(1);
                            response.setRetained(false);
                            publishExecutorService.execute(() -> {
                                try {
                                    System.out.println("Before publish: " + payload);
                                    client.publish(Config.TOPIC_OUT, response);
                                    System.out.println("After publish: " + payload);
                                } catch (MqttException e) {
                                    e.printStackTrace();
                                }
                            });
                        }  
                    }

                    if(payload.equals(Config.REQUEST_START_IRRIGATION)){
                        synchronized(irrigationLock){
                            if(irrigationSystem.hasFault()){
                                publishExecutorService.execute(() -> {
                                    System.out.println("Before publish: " + payload);
                                    publishIrrigationFaultMessage(client);
                                    System.out.println("After publish: " + payload);
                                    
                                });
                                return;
                            }

                            boolean isActive = irrigationSystem.isActive();
                            if(isActive){
                                publishExecutorService.execute(() -> {
                                    System.out.println("Before publish: " + payload);
                                    publishIrrigationStatus(client, Config.RESPONSE_IRRIGATION_ON);
                                    System.out.println("After publish: " + payload);
                                });
                            }else{
                                irrigationSystem.activate();
                                if(irrigationSystem.hasFault()){
                                    publishExecutorService.execute(() -> {
                                        System.out.println("Before publish: " + payload);
                                        publishIrrigationFaultMessage(client);
                                        System.out.println("After publish: " + payload);
                                    });
                                    return;
                                }
                                publishExecutorService.execute(()->{
                                    System.out.println("Before publish: " + payload);
                                    publishIrrigationStatus(client, Config.RESPONSE_IRRIGATION_ON);
                                    System.out.println("After publish: " + payload);
                                });
                            }

                            if(irrigationTask != null && !irrigationTask.isDone()){
                                irrigationTask.cancel(false);
                            }

                            long index = ++irrigationIndex;

                            irrigationTask = executorService.schedule(() -> {
                                synchronized(irrigationLock){
                                    if(index != irrigationIndex){
                                        return;
                                    }
                                
                                    irrigationSystem.deactivate();
                                    if(irrigationSystem.hasFault()){
                                        System.out.println("Before publish: " + payload);
                                        publishIrrigationFaultMessage(client);
                                        System.out.println("After publish: " + payload);
                                        return;
                                    }
                                    System.out.println("Before publish: " + payload);
                                    publishIrrigationStatus(client, Config.RESPONSE_IRRIGATION_OFF);
                                    System.out.println("After publish: " + payload);
                                }
                            }, 30, TimeUnit.SECONDS);
                        }
                    }

                    if(payload.equals(Config.REQUEST_STOP_IRRIGATION)){
                        synchronized(irrigationLock){
                            System.out.println("Stop requested, fault: " + irrigationSystem.hasFault() + ", isActive:" + irrigationSystem.isActive());
                            if(irrigationSystem.hasFault()){
                                publishExecutorService.execute(()->{
                                    System.out.println("Before publish: " + payload);
                                    publishIrrigationFaultMessage(client);
                                    System.out.println("After publish: " + payload);
                                });
                                return;
                            }

                            irrigationIndex++;
                            
                            if(irrigationTask != null && !irrigationTask.isDone()){
                                irrigationTask.cancel(false);    
                            }
                            
                            irrigationTask = null;

                            boolean isActive = irrigationSystem.isActive();
                            if(isActive){
                                irrigationSystem.deactivate();
                                if(irrigationSystem.hasFault()){
                                    publishExecutorService.execute(()->{
                                        System.out.println("Before publish: " + payload);
                                        publishIrrigationFaultMessage(client);
                                        System.out.println("After publish: " + payload);
                                    });
                                    return;
                                }
                            }
                            publishExecutorService.execute(()->{
                                System.out.println("Before publish: " + payload);
                                publishIrrigationStatus(client, Config.RESPONSE_IRRIGATION_OFF);
                                System.out.println("After publish: " + payload);
                            });
                        }
                    }
                    System.out.println("Callback complete: " + payload);
                }

                private void publishIrrigationStatus(MqttClient client, String irrigationStatus) {
                    MqttMessage response;
                    response = new MqttMessage((Config.RESPONSE_STATUS + ";" + irrigationStatus).getBytes());
                    response.setQos(0);
                    response.setRetained(false);
                    publishExecutorService.execute(()->{
                        try {
                            System.out.println("Status: " + irrigationStatus);
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                    }
                    });
                }

                private void publishIrrigationFaultMessage(MqttClient client) {
                    MqttMessage response;
                    response = new MqttMessage((Config.RESPONSE_FAULT + ";" + FaultType.IRRIGATION_SYSTEM_FAULT).getBytes());
                    response.setQos(1);
                    response.setRetained(false);
                    publishExecutorService.execute(()->{
                        try {
                            client.publish(Config.TOPIC_OUT, response);
                        } catch (MqttException e) {
                            e.printStackTrace();
                        }
                    });
                }

                @Override
                public void connectionLost(Throwable cause) {
                    System.out.println("MQTT connection lost: " + cause);
                }

                @Override
                public void deliveryComplete(IMqttDeliveryToken token) {
                    System.out.println("The message was delivered.");
                }
            });
            
            client.subscribe(Config.TOPIC_IN);

            synchronized(client){
                client.wait();
            }
        }catch(MqttException e){
        e.printStackTrace();
        } catch (InterruptedException e) {
            e.printStackTrace();
        }finally{
            executorService.shutdown(); // Disable new tasks from being submitted
            publishExecutorService.shutdown();
            try {
                // Wait a while for existing tasks to terminate
                if (!executorService.awaitTermination(60, TimeUnit.SECONDS)) {
                    executorService.shutdownNow(); // Cancel currently executing tasks
                    // Wait a while for tasks to respond to being cancelled
                    if (!executorService.awaitTermination(60, TimeUnit.SECONDS))
                        System.err.println("Pool did not terminate");
                }
                // Wait a while for existing tasks to terminate
                if (!publishExecutorService.awaitTermination(60, TimeUnit.SECONDS)) {
                    publishExecutorService.shutdownNow(); // Cancel currently executing tasks
                    // Wait a while for tasks to respond to being cancelled
                    if (!publishExecutorService.awaitTermination(60, TimeUnit.SECONDS))
                        System.err.println("Pool did not terminate");
                }
            } catch (InterruptedException ie) {
                // (Re-)Cancel if current thread also interrupted
                executorService.shutdownNow();
                publishExecutorService.shutdownNow();
                // Preserve interrupt status
                Thread.currentThread().interrupt();
            }
        }
    }
}
