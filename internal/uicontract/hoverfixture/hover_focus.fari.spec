scenario focus_during_hover_gap
    entry scenario_event
    seed 42
    event at 0ms call 0
    event at 0ms call 1
    event at 249ms call 2
    event at 250ms call 3
    event at 260ms call 4
    event at 340ms call 5
    event at 540ms call 6
    event at 550ms call 7
    assert approved_trace oracle_examples() == true "every step matches its independent expected observation and rejects mutations"
end
