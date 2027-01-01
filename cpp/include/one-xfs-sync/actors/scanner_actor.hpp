#pragma once

#include "one-xfs-sync/actors/orchestrator_actor.hpp"

class scanner_actor : public supervised_actor
{
    private:
            
    protected:
        void on_receive(message& msg) override;
        void on_cleanup() noexcept override;
        void on_init() override;

    public:

};