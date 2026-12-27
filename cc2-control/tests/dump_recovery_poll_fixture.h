/* Included by test_dump_filament.c. Drive the HTTP handlers and MQTT client
 * on the same clock without changing the monotonic deadlines under test. */
static _Thread_local time_t poll_clock;
time_t time(time_t *out) {
    struct timespec ts;
    if(!poll_clock)assert(!clock_gettime(CLOCK_REALTIME,&ts));
    time_t now=poll_clock?poll_clock:ts.tv_sec;
    if(out)*out=now;
    return now;
}

enum { POLL_SECONDS=1200 };
struct poll_event {
    unsigned char job, silent, page, down, forgotten, bad, delta, press, sync;
};

/* Randomize independently of traffic so both clients see exactly the same
 * printer. Seed 2683 reproduces two jobs across a long silence and reconnects. */
static int poll_timeline(struct poll_event *events,unsigned seed) {
    srandom(seed);
    int recovery=random()%3?0:random()%500;
    int kind=random()%4;
    for(int t=random()%500;t<POLL_SECONDS;){
        int job=1+random()%2, length=30+random()%400;
        while(length--&&t<POLL_SECONDS)events[t++].job=job;
        t+=50+random()%300;
    }
    for(int n=random()%3;n>0;n--){
        int t=random()%POLL_SECONDS, length=random()%500;
        while(length--&&t<POLL_SECONDS)events[t++].silent=1;
    }
    int always=random()%3;
    for(int t=0;t<POLL_SECONDS;){
        int length=20+random()%300, open=always||random()%2;
        while(length--&&t<POLL_SECONDS)events[t++].page=open;
    }
    int drops=random()%2?random()%4:8+random()%8;
    while(drops--){
        int t=random()%POLL_SECONDS;
        long draw=random();
        int length=1+draw%(random()%2?3:60);
        while(length--&&t<POLL_SECONDS)events[t++].down=1;
    }
    for(int n=random()%6;n>0;n--)events[random()%POLL_SECONDS].press=1;
    for(int n=random()%4;n>0;n--)events[random()%POLL_SECONDS].bad=1;
    if(random()%2)for(int n=random()%6;n>0;n--)events[random()%POLL_SECONDS].delta=1;
    for(int n=random()%3?0:2;n>0;n--){
        int t=random()%POLL_SECONDS, length=30+random()%200;
        while(length--&&t<POLL_SECONDS)events[t++].forgotten=1;
    }
    if(kind==0)events[random()%POLL_SECONDS].sync=1;
    if(kind==1)for(int i=0;i<20;i++)events[random()%POLL_SECONDS].sync=1;
    if(kind==2){
        int period=2+random()%20;
        for(int t=random()%POLL_SECONDS,end=t+300;t<end&&t<POLL_SECONDS;t+=period)events[t].sync=1;
    }
    if(kind==3)for(int t=1;t<POLL_SECONDS;t++){
        if((events[t].job&&!events[t-1].job)||(!events[t].down&&events[t-1].down)){
            for(int i=0;i<3;i++){
                int at=t+random()%30;
                if(at<POLL_SECONDS)events[at].sync=1;
            }
        }
    }
    return recovery;
}

enum poll_mode { BASE_POLLS, RECOVERY_POLLS, RECOVERY_SYNC, HTTP_POLLS, HTTP_CACHED_JOB, HTTP_SECOND_JOB,
                 HTTP_SYNC_JOBS, IDLE_RETRIES };
/* Keep the job fields from captured method 1002 replies, including the
 * empty idle state. A missing field exercises a different recovery guard. */
static const char *const poll_reply[]={
    "{\"method\":1002,\"id\":1002,\"result\":{\"error_code\":0,\"machine_status\":{\"status\":1,\"sub_status\":0},\"print_status\":{\"state\":\"\"}}}",
    "{\"method\":1002,\"id\":1002,\"result\":{\"error_code\":0,\"machine_status\":{\"status\":2},\"print_status\":{\"state\":\"printing\"}}}",
    "{\"method\":1002,\"id\":1002,\"result\":{\"error_code\":0,\"machine_status\":{\"status\":2,\"sub_status\":2501},\"print_status\":{\"state\":\"paused\"}}}"
};
static const char poll_missing_state[]="{\"method\":1002,\"result\":{\"machine_status\":{\"status\":1}}}";

static int run_poll_timeline(const struct poll_event *events,int seconds,int recovery,
                             unsigned attempts,enum poll_mode mode,const char *idle,unsigned char *veto) {
    int pair[2],registration=0,snapshot=0,ping=0;
    const char *own="elegoo/test/control/api_response";
    poll_clock=1800000000;
    motion_status_fixture(pair);
    machine.canvas_discovery_complete=1;
    machine.last_ping=machine.last_app_ping=poll_clock;
    machine.automatic_snapshot_attempts=attempts;
    int cached=mode==HTTP_CACHED_JOB||mode==HTTP_SECOND_JOB||mode==HTTP_SYNC_JOBS;
    publish_test_status(pair[1],own,cached?poll_reply[1]:poll_reply[0]);
    if(mode==HTTP_SECOND_JOB||mode==HTTP_SYNC_JOBS||mode==IDLE_RETRIES){
        /* Start recovery after an unanswered page budget and a missed check. */
        machine.unanswered_motion_polls=9;
        assert(!mqtt_refresh_motion_snapshot(&machine,SNAPSHOT_PAGE,0));
        if(mode==HTTP_SECOND_JOB)poll_clock+=60;
    }
    int synced=0,released=-1;
    for(int t=0;t<seconds;t++){
        const struct poll_event *e=&events[t];
        poll_clock++;
        if(e->down&&machine.connected){
            close(pair[1]);
            mqtt_close(&machine);
            registration=snapshot=ping=0;
        }else if(!e->down&&!machine.connected){
            assert(!socketpair(AF_UNIX,SOCK_STREAM|SOCK_NONBLOCK,0,pair));
            machine.fd=pair[0];
            machine.connected=1;
            machine.discovery_ready_at=poll_clock+15;
            machine.last_ping=poll_clock;
        }
        if(machine.connected){
            if(registration&&!e->forgotten)
                publish_test_status(pair[1],"elegoo/test/control/register_response",
                                    "{\"client_id\":\"control\",\"error\":\"ok\"}");
            if(snapshot&&!e->silent&&!e->forgotten)
                publish_test_status(pair[1],own,e->job?poll_reply[e->job]:idle);
            if(ping&&!e->forgotten)publish_test_status(pair[1],own,"{\"type\":\"PONG\"}");
            if(e->bad)publish_test_status(pair[1],"elegoo/test/api_status","{\"machine_status\":");
            if(e->delta)publish_test_status(pair[1],"elegoo/test/api_status",e->job?
                "{\"method\":6000,\"result\":{\"machine_status\":{\"status\":2}}}":
                "{\"method\":6000,\"result\":{\"machine_status\":{\"progress\":3}}}");
            if(mode==HTTP_SYNC_JOBS&&(t==20||t==100))
                publish_test_status(pair[1],"elegoo/test/api_status",t==20?
                    "{\"method\":6000,\"result\":{\"machine_status\":{\"status\":1},\"print_status\":{\"state\":\"complete\"}}}":
                    "{\"method\":6000,\"result\":{\"machine_status\":{\"status\":2},\"print_status\":{\"state\":\"printing\"}}}");
        }
        /* Missed polls must not spend the three slower discovery attempts. */
        if(mode==HTTP_POLLS&&t==recovery)assert(machine.automatic_snapshot_attempts==6&&machine.job_poll_gap);
        dump_recovery_required=t>=recovery;
        /* b61ba2e9 used normal discovery, unbounded page refreshes and
         * refused Sync. Its cache and job veto rules are unchanged. */
        mqtt_tick(&machine,mode!=BASE_POLLS&&dump_recovery_required);
        if(e->sync&&dump_recovery_required){
            if(mode==HTTP_POLLS||mode==HTTP_SYNC_JOBS){
                request_action("/api/canvas/refresh","","202 Accepted");
                synced=1;
            }
            if(mode==RECOVERY_SYNC||mode==IDLE_RETRIES)
                assert((mqtt_sync_canvas(&machine,1)==0)==(machine.connected&&machine.registered));
        }
        if(e->page&&t%3==0){
            if(mode==HTTP_POLLS)
                request_control_http("GET","/api/printer","X-CC2-Motion: 1\r\n","","200 OK");
            else if(!mqtt_motion_fresh(&machine)||poll_clock-machine.motion_snapshot_at>=10)
                mqtt_refresh_motion_snapshot(&machine,SNAPSHOT_PAGE,mode==BASE_POLLS||dump_recovery_required);
        }
        if(mode==HTTP_SYNC_JOBS){
            if(t==40||t==50)action("system:heaters_off","Job state unknown");
            if(t==60){
                assert(!dump_recovery_job_active(&machine,&console));
                action("system:heaters_off","202 Accepted");
                wait_for_test_console();
            }
            if(t==227)assert(machine.snapshot_len&&!machine.job_status_active&&!machine.job_state_active);
            if(t==306||t==322){
                request_action("/api/recovery/reboot","REBOOT_AFTER_EMERGENCY","409 Conflict");
                action("system:heaters_off","Job state unknown");
                assert(!reboot_pending);
            }
        }
        if(e->press&&dump_recovery_required){
            int blocked=dump_recovery_job_active(&machine,&console);
            if(mode==IDLE_RETRIES&&!blocked){
                released=t;
                break;
            }
        }
        registration=snapshot=ping=0;
        if(machine.connected){
            char buf[4096];
            ssize_t n=recv(pair[1],buf,sizeof(buf),MSG_DONTWAIT);
            if(n>0){
                registration=memmem(buf,(size_t)n,"api_register",12)!=NULL;
                snapshot=memmem(buf,(size_t)n,"\"method\":1002",13)!=NULL;
                ping=memmem(buf,(size_t)n,"\"PING\"",6)!=NULL;
            }
        }
        if(mode==HTTP_CACHED_JOB||mode==HTTP_SECOND_JOB){
            /* Only a missed poll needs extra discovery. Drop its first reply. */
            if(t<=81)assert(snapshot==(mode==HTTP_SECOND_JOB&&(t==21||t==81)));
            if(t==82&&mode==HTTP_SECOND_JOB)
                assert(machine.snapshot_len&&!machine.job_status_active&&!machine.job_state_active);
            if(t==206||t==222){
                action("system:heaters_off","409 Conflict");
                request_action("/api/recovery/reboot","REBOOT_AFTER_EMERGENCY","409 Conflict");
                assert(!reboot_pending);
            }
        }
        if(veto&&dump_recovery_required){
            /* Observing the veto must not send another snapshot request. */
            int fd=machine.fd;
            machine.fd=-1;
            veto[t]=!!dump_recovery_job_active(&machine,&console);
            machine.fd=fd;
        }
    }
    if(mode==HTTP_POLLS){
        assert(machine.registered&&machine.snapshot_len&&machine.job_status_active);
        action("system:heaters_off","409 Conflict");
        request_action("/api/recovery/reboot","REBOOT_AFTER_EMERGENCY","409 Conflict");
        assert(!reboot_pending);
        expect_snapshot_request(pair[1]);
        publish_test_status(pair[1],own,poll_missing_state);
        /* Verify the idle recovery path with and without a polling page.
         * A refused press inside the throttle can use the next page poll. */
        for(int check=0;check<2;check++){
            if(!synced)poll_clock+=10;
            action("system:heaters_off","Job state unknown");
            if(synced){
                poll_clock+=12;
                request_control_http("GET","/api/printer","X-CC2-Motion: 1\r\n","","200 OK");
            }
            expect_snapshot_request(pair[1]);
            publish_test_status(pair[1],own,poll_reply[0]);
        }
        assert(!dump_recovery_job_active(&machine,&console));
    }
    dump_recovery_required=0;
    if(machine.connected)close(pair[1]);
    mqtt_close(&machine);
    poll_clock=0;
    return released;
}

static void dump_recovery_closed_pages(int sync) {
    struct poll_event events[POLL_SECONDS]={0};
    int recovery=260, reconnect=recovery+33;
    for(int t=0;t<reconnect+120;t++){
        events[t].page=t<recovery;
        events[t].silent=t<reconnect;
        events[t].down=t==1||(t>=reconnect-3&&t<reconnect);
        events[t].job=t>=reconnect;
        events[t].sync=sync&&t==reconnect+20;
    }
    run_poll_timeline(events,reconnect+120,recovery,0,HTTP_POLLS,poll_reply[0],NULL);
}

static void dump_recovery_second_job(void) {
    /* A was cached before the first disconnect. B starts during the next
     * disconnect. No page, Sync or user action between the two jobs. */
    struct poll_event events[POLL_SECONDS]={0};
    for(int t=0;t<=222;t++){
        events[t].down=(t>=1&&t<5)||(t>=200&&t<210);
        events[t].silent=t<81;
        events[t].job=t>=205;
    }
    run_poll_timeline(events,223,0,9,HTTP_CACHED_JOB,poll_reply[0],NULL);
    run_poll_timeline(events,223,0,9,HTTP_SECOND_JOB,poll_reply[0],NULL);
}

static void dump_recovery_sync_jobs(void) {
    /* A finishes after Sync. After two checks, B ends during a drop.
     * The idle discovery reply for B must not expose C in the next drop. */
    struct poll_event events[323]={0};
    events[5].sync=1;
    for(int t=0;t<=322;t++){
        events[t].down=(t>=200&&t<210)||(t>=300&&t<310);
        events[t].job=t<20||(t>=100&&t<205)||t>=305;
    }
    run_poll_timeline(events,323,0,9,HTTP_SYNC_JOBS,poll_reply[0],NULL);
}

static void dump_recovery_interrupted_checks(void) {
    /* A drop, bad frame or job between checks must cost one more retry. */
    for(int i=0;i<3;i++){
        struct poll_event events[120]={0};
        for(int t=30;t<120;t+=20)events[t].press=1;
        events[34].down=i==0;
        events[34].bad=i==1;
        events[34].delta=events[34].job=i==2;
        int released=run_poll_timeline(events,120,0,9,IDLE_RETRIES,poll_reply[0],NULL);
        assert(released==(i==0?110:90));
    }
    /* The refused press is throttled. Discovery gets the next slot,
     * but its idle reply cannot serve as the first confirmation. */
    int pair[2];
    poll_clock=1800000000;
    motion_status_fixture(pair);
    machine.snapshot_len=0;
    machine.unanswered_motion_polls=9;
    assert(!mqtt_refresh_motion_snapshot(&machine,SNAPSHOT_PAGE,0));
    assert(dump_recovery_job_active(&machine,&console)==DUMP_JOB_UNKNOWN);
    poll_clock+=10;
    assert(mqtt_refresh_motion_snapshot(&machine,SNAPSHOT_DISCOVERY,1));
    expect_snapshot_request(pair[1]);
    publish_test_status(pair[1],"elegoo/test/control/api_response",poll_reply[0]);
    assert(machine.job_poll_gap==JOB_POLL_GAP);
    close(pair[1]);
    mqtt_close(&machine);
    poll_clock=0;
}

static void dump_recovery_idle_retries(int interval) {
    enum { SECONDS=300 };
    for(int page=0;page<=1;page++)for(int offset=0;offset<12;offset++){
        struct poll_event events[SECONDS]={0};
        for(int t=0;t<SECONDS;t++){
            events[t].page=page;
            events[t].sync=t%20<5;
            events[t].press=t>=30+offset&&(t-30-offset)%interval==0;
        }
        int released=run_poll_timeline(events,SECONDS,0,9,IDLE_RETRIES,poll_reply[0],NULL);
        if(released<0)fprintf(stderr,"Idle still blocked, interval %d, page %d, offset %d\n",interval,page,offset);
        assert(released>=30+offset+2*interval);
    }
}

/* Replay both the captured idle shape and a partial reply accepted on base. */
static void dump_recovery_poll_timelines(unsigned first,unsigned end) {
    for(unsigned seed=first;seed<end;seed++){
        struct poll_event events[POLL_SECONDS]={0};
        int recovery=poll_timeline(events,seed);
        unsigned attempts=random()%2?9:0;
        for(int variant=0;variant<3;variant++){
            int partial=variant==1;
            if(variant==2){
                /* Preserve the sparse traces above, then add repeated Sync
                 * and bursts of retries at both fast and slow human paces. */
                for(int burst=0;burst<5;burst++){
                    int start=random()%POLL_SECONDS,step=2+random()%29;
                    for(int t=start;t<POLL_SECONDS&&t<start+6;t++)events[t].sync=1;
                    for(int t=start;t<POLL_SECONDS&&t<start+6*step;t+=step)events[t].press=1;
                }
            }
            unsigned char base[POLL_SECONDS]={0},actual[POLL_SECONDS]={0};
            const char *idle=partial?poll_missing_state:poll_reply[0];
            run_poll_timeline(events,POLL_SECONDS,recovery,attempts,BASE_POLLS,idle,base);
            for(int mode=RECOVERY_POLLS;mode<=RECOVERY_SYNC;mode++){
                run_poll_timeline(events,POLL_SECONDS,recovery,attempts,mode,idle,actual);
                for(int t=recovery;t<POLL_SECONDS;t++){
                    if(base[t]&&!actual[t])
                        fprintf(stderr,"Lost job veto at seed %u, second %d, mode %d, variant %d\n",
                                seed,t,mode,variant);
                    assert(!base[t]||actual[t]);
                }
            }
        }
    }
}

static void dump_recovery_poll_sample(void) {
    dump_recovery_poll_timelines(2683,2684);
    dump_recovery_poll_timelines(0,32);
}
