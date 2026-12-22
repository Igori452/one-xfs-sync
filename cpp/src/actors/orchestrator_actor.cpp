#include "one-xfs-sync/actors/orchestrator_actor.hpp"

supervised_actor::supervised_actor(actor_ref_t orchestrator) : orchestrator_(std::move(orchestrator)) 
{
    if (!orchestrator_)
    {
        throw std::invalid_argument("Orchestrator cannot be null");
    }
}

void supervised_actor::on_reset() 
{
    on_cleanup();
    on_init();
}

bool supervised_actor::handle_system_message(const message& msg)
{

}