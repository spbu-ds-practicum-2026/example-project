package main

type uiStep struct {
	ID       string `json:"id"`
	Scenario string `json:"scenario"`
	Label    string `json:"label"`
	Expected string `json:"expected"`
}

var presentationSteps = []uiStep{
	{"topup", "T1", "Пополнить А с восстановлением адаптера", "На карте одно списание, на счёте А 1 000 ₽."},
	{"lose-t1", "T1", "Отправить T1 и потерять ответ", "Bank фиксирует перевод. Клиент получает таймаут."},
	{"retry-t1", "T1", "Повторить T1 с тем же ключом", "Та же операция. А — 900 ₽, Б — 100 ₽."},
	{"stop-broker", "T2", "Остановить RabbitMQ", "Gateway и Bank продолжают обслуживать счета."},
	{"send-t2", "T2", "Провести T2", "А — 800 ₽, Б — 200 ₽. Событие T2 ожидает в outbox."},
	{"send-t3", "T3", "Провести T3", "А — 700 ₽, Б — 300 ₽. В outbox ожидают T2 и T3."},
	{"start-broker", "T3", "Запустить RabbitMQ", "Analytics запишет T2 в ClickHouse и остановится до подтверждения доставки."},
	{"start-analytics", "T3", "Возобновить Analytics", "Брокер повторит доставку. В истории T2 и T3 появятся по одному разу."},
	{"stop-master", "T4", "Остановить мастер PostgreSQL", "Шард A выбирает новый мастер. Начинается измерение времени переключения."},
	{"send-t4", "T4", "Провести T4 с повтором", "Запись примет новый мастер. А — 600 ₽, Б — 400 ₽."},
	{"return-master", "T4", "Вернуть прежний мастер", "Узел вернётся в роли реплики и отклонит запись."},
	{"begin-move", "T5", "Добавить шард C и начать перенос", "Перенос счёта Б остановится в фазе STARTED."},
	{"send-t5", "T5", "Отправить T5 во время переноса", "Первая попытка попадёт между началом и завершением переноса."},
	{"finish-move", "T5", "Завершить перенос и повторить T5", "Счёт Б перейдёт на C. На обоих счетах будет по 500 ₽."},
	{"verify-final", "T5", "Сверить итог показа", "Одно пополнение, пять списаний и пять соответствующих зачислений."},
}

func stepsFor(mode string) []uiStep {
	if mode == "full" {
		return presentationSteps
	}
	var steps []uiStep
	for _, step := range presentationSteps {
		if step.Scenario == mode {
			steps = append(steps, step)
		}
	}
	return steps
}

// Counts include the top-up on A. A negative count denotes a deliberately
// unavailable or still converging history during this checkpoint.
type uiCheckpoint struct{ a, b, historyA, historyB int }

func initialCheckpoint(mode string) uiCheckpoint {
	switch mode {
	case "T2":
		return uiCheckpoint{900, 100, 2, 1}
	case "T3":
		return uiCheckpoint{800, 200, 2, 1}
	case "T4":
		return uiCheckpoint{700, 300, 4, 3}
	case "T5":
		return uiCheckpoint{600, 400, 5, 4}
	default:
		return uiCheckpoint{}
	}
}

func afterStep(id string, before uiCheckpoint) uiCheckpoint {
	switch id {
	case "topup":
		return uiCheckpoint{1000, 0, 1, 0}
	case "lose-t1":
		return uiCheckpoint{900, 100, -1, -1}
	case "retry-t1":
		return initialCheckpoint("T2")
	case "send-t2":
		return initialCheckpoint("T3")
	case "send-t3":
		return uiCheckpoint{700, 300, 2, 1}
	case "start-broker":
		return uiCheckpoint{700, 300, -1, -1}
	case "start-analytics":
		return initialCheckpoint("T4")
	case "send-t4":
		return uiCheckpoint{600, 400, -1, -1}
	case "return-master":
		return initialCheckpoint("T5")
	case "send-t5":
		return uiCheckpoint{-1, -1, -1, -1}
	case "finish-move", "verify-final":
		return uiCheckpoint{500, 500, 6, 5}
	default:
		return before
	}
}
