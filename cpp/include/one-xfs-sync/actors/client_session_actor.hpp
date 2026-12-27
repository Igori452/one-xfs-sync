#include "one-xfs-sync/actors/orchestrator_actor.hpp"
#include "one-xfs-sync/epoll_manager/epoll_manager.h"

class client_session_actor : public net_actor
{
    private:
        struct client
        {
            uint64_t session_id;
            unique_fd client_fd;
        };        

        std::map<client, net_framer> clients_;

    protected:
        void on_receive(message& msg) override;

        void on_cleanup() noexcept override;
        void on_init() override;    

        void handle_net_event(net_event_t event) override;

    public:
        client_session_actor() = default;
        client_session_actor(actor_ref_t orchestrator);
        void add_new_client();

        ~client_session_actor();
};