package main

import (
	"encoding/json"
	"fmt"
	"time"
	"context"

	"github.com/IBM/sarama"
)

type ProductInfo struct{
	SKU int64 
	Price float64 
	Cnt int64
}

type OrderInfo struct{
	UserID int64 
	CreatedAt time.Time 
	Products []ProductInfo 
}

type Consumer struct{
	ID int 
}

// Действия выполняющиеся при запуске консьюмера
func (consumer *Consumer) Setup(sarama.ConsumerGroupSession) error{
	return nil
}

// Действия выполняющиеся при остановке консьюмера
func (consumer *Consumer) Cleanup(sarama.ConsumerGroupSession) error{
	return nil 
}

// Потребление сообщений
func (consumer *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error{
	for message := range claim.Messages(){
		var msg OrderInfo 
		err := json.Unmarshal(message.Value, &msg)
		if err != nil{
			fmt.Printf("Error unmarshaling message: %s\n", err)
		}

		fmt.Printf("Msg: %v\n", msg.UserID)

		// Помечаем, что сообщение обработано
		session.MarkMessage(message, "")
	}
	return nil
}

// Подписываем консьюмера
func subscribe(ctx context.Context, topic string, consumerGroup sarama.ConsumerGroup) error{
	consumer := Consumer{}

	go func(){
		for{
			if err := consumerGroup.Consume(ctx, []string{topic}, &consumer); err != nil{
				fmt.Printf("Error from consumer: %v\n", err)
			}
			if ctx.Err() != nil{
				return
			}
		}
	}()

	return nil 
}

var brokers []string = []string{"212.162.155.129:9095", "212.162.155.129:9096", "212.162.155.129:9097"}

func StartConsuming(ctx context.Context) error{
	config := sarama.NewConfig()
	config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin 
	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	consumerGroup, err := sarama.NewConsumerGroup(brokers, "analitic", config)

	if err != nil{
		return err 	
	}

	return subscribe(ctx, "test", consumerGroup)
}

func main(){
	ctx := context.Background() 

	err := StartConsuming(ctx) 
	if err != nil{
		return 
	}

	for{
		
	}

}
